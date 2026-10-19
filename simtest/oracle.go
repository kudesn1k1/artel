package simtest

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/kudesn1k1/artel"
)

// History is the trace distilled for oracles: plain data about one run with
// the scheduler's vocabulary left behind. Run derives it from the Trace; a
// test over live engines builds it by hand and calls Check directly.
type History struct {
	Nodes      []string   // the run's nodes
	Ops        []Op       // accepted ops only: an op the subject refused is owed to nobody
	Sends      []Send     // every message handed to the network, in trace order
	Deliveries []Delivery // in trace order (ascending Seq) — the relay closure relies on it
	Crashed    []string   // dead at the END of the run, sorted; what they did while alive stands
	Restarted  []string   // restarted at least once during the run, sorted
	End        Dur        // the instant the run was observed
}

// Op is one accepted local mutation: incarnation Inc of Node applied Op at
// trace row Seq. Inc counts from 1, as on the lifecycle rows; a hand-built
// history that does not track incarnations leaves it zero.
type Op struct {
	T        Dur
	Seq      uint64
	Node, Op string
	Inc      int
}

// Send is one message handed to the network: From sent a Kind ("push",
// "pull" or "ack") to To at trace row Seq.
type Send struct {
	T              Dur
	Seq            uint64
	From, To, Kind string
}

// Delivery is one message handed to a node: To received a Kind ("push",
// "pull" or "ack") from From at trace row Seq; Sent is the row of the send it
// came from, and Err is set when the receiver refused the message. A push can
// carry state only if it was sent after that state existed, so the oracles
// order by Sent — never by T, which cannot order rows within one instant.
type Delivery struct {
	T                   Dur
	Seq, Sent           uint64
	From, To, Kind, Err string
}

// Violation is one verdict: Oracle is the reporting oracle's Name, Detail
// names the nodes and values involved.
type Violation struct {
	Oracle, Detail string
}

// Oracle judges a run from plain data — a test oracle in the software-testing
// sense: it decides whether the observed outcome is correct, never how the
// run got there. Check receives the History and one Observation per node
// (matched by Observation.Node) and returns every violation it can attest
// to. An oracle that cannot read its input reports that as a violation rather
// than staying silent, so silence always means "checked and clean".
type Oracle interface {
	Name() string
	Check(h History, final []Observation) []Violation
}

type convergenceOracle struct{}

var _ Oracle = (*convergenceOracle)(nil)

func (o convergenceOracle) Name() string {
	return "convergence"
}

func (o convergenceOracle) Check(h History, final []Observation) []Violation {
	if len(h.Nodes) == 0 {
		return []Violation{}
	}

	if len(h.Nodes) != len(final) {
		panic(fmt.Sprintf("simtest: got %d observations for %d nodes", len(final), len(h.Nodes)))
	}

	crashed := make(map[string]struct{}, len(h.Crashed))
	for _, v := range h.Crashed {
		crashed[v] = struct{}{}
	}

	violations := make([]Violation, 0, len(h.Nodes))
	first, ok := findFirstLiveNode(final, crashed)
	if !ok {
		return violations
	}

	for _, f := range final {
		if _, ok := crashed[f.Node]; ok {
			continue
		}
		if !bytes.Equal(first.State, f.State) {
			violations = append(violations, Violation{Oracle: o.Name(), Detail: fmt.Sprintf("%s state mismatches %s. got: %s, want: %s", f.Node, first.Node, f.Value, first.Value)})
		}
	}

	return violations
}

// Convergence checks strong eventual consistency: every live node's State is
// byte-equal to every other's. It compares State, never Value — equal values
// do not imply equal states. Dead nodes are not compared; with no live node
// there is nothing to compare and the oracle is silent.
func Convergence() Oracle {
	return convergenceOracle{}
}

type counterSumOracle struct{}

var _ Oracle = (*counterSumOracle)(nil)

func (c counterSumOracle) Name() string {
	return "counter_sum"
}

func (c counterSumOracle) Check(h History, final []Observation) []Violation {
	if len(h.Nodes) == 0 {
		return []Violation{}
	}

	if len(h.Nodes) != len(final) {
		panic(fmt.Sprintf("simtest: got %d observations for %d nodes", len(final), len(h.Nodes)))
	}

	crashed := make(map[string]struct{}, len(h.Crashed))
	for _, v := range h.Crashed {
		crashed[v] = struct{}{}
	}

	violations := make([]Violation, 0, len(h.Nodes))

	// Process operations from crashed nodes, we cannot reliably track whether these operations were delivered so we compute the set of expected values
	// prefixes are used because operations of a dead node reach other nodes only as prefix
	prefByNode := make(map[string][]int, len(h.Nodes))

	expected := 0
	for _, o := range h.Ops {
		parsedOp, err := parseCounterOp(o.Op)
		if err != nil {
			violations = append(violations, Violation{Oracle: c.Name(), Detail: fmt.Sprintf("error parsing op: %s", err)})
			return violations
		}

		if _, ok := crashed[o.Node]; !ok {
			expected += parsedOp
			continue
		}

		key := replicaID(o.Node, o.Inc)
		if _, ok := prefByNode[key]; !ok {
			prefByNode[key] = []int{0}
		}
		cur := prefByNode[key][len(prefByNode[key])-1]
		prefByNode[key] = append(prefByNode[key], cur+parsedOp)
	}

	expectedSet := map[int]struct{}{
		expected: {},
	}

	for _, prefs := range prefByNode {
		newExpectedSet := make(map[int]struct{}, len(expectedSet))
		for exp := range expectedSet {
			for _, pref := range prefs {
				newExpectedSet[exp+pref] = struct{}{}
			}
		}
		expectedSet = newExpectedSet
	}

	expectedVals := slices.Sorted(maps.Keys(expectedSet))
	for _, o := range final {
		if _, ok := crashed[o.Node]; ok {
			continue
		}
		observed, err := strconv.Atoi(o.Value)
		if err != nil {
			violations = append(violations, Violation{Oracle: c.Name(), Detail: fmt.Sprintf("error parsing observed value for node %s, got: %s", o.Node, o.Value)})
			continue
		}
		if _, ok := expectedSet[observed]; !ok {
			violations = append(violations, Violation{Oracle: c.Name(), Detail: fmt.Sprintf("%s node value does not match expected. got: %d, expected one of %v", o.Node, observed, expectedVals)})
		}
	}

	return violations
}

// CounterSum checks a counter subject for lost or duplicated updates against
// the op log: ops are written "inc:N" or "dec:N", and every live node's Value
// is read as a decimal integer. Its reference point is outside the replicas,
// so it catches a wrong value the replicas agree on, which Convergence
// cannot. The ops of origins alive at the end are owed exactly — a node that
// restarted and came back owes the ops of all its incarnations. The ops of a
// node dead at the end may die with it, but only from some point on: each of
// its replicas, one per incarnation, reaches the survivors as a prefix of its
// ops in trace order, so a live Value must equal the live origins' sum plus
// one prefix sum per dead replica. That assumes the subject applies one
// replica's ops in order, as causal delivery does; with dead origins the
// check accepts a set of values and is weaker. An op outside the vocabulary
// makes the expected values unknowable: that is reported and no value is
// judged; a Value that is not a number is reported for its node. Dead nodes
// are not read.
func CounterSum() Oracle {
	return counterSumOracle{}
}

// Pattern is the dissemination the subject claims; EventualDelivery holds it
// to that claim.
type Pattern int

const (
	// Direct: the origin itself pushes to every peer. An update reached y if
	// a push from the origin to y was sent after the op.
	Direct Pattern = iota
	// Relay: a causal chain suffices. An update reached y if pushes chained
	// from the origin to y, each sent after its sender learned the update.
	Relay
)

func (p Pattern) String() string {
	switch p {
	case Direct:
		return "direct"
	case Relay:
		return "relay"
	default:
		return "unknown"
	}
}

type deliveryOracle struct {
	Pattern Pattern
}

var _ Oracle = (*deliveryOracle)(nil)

func (d deliveryOracle) Name() string {
	return fmt.Sprintf("delivery/%s", d.Pattern.String())
}

func (d deliveryOracle) Check(h History, final []Observation) []Violation {
	var violations []Violation

	for _, op := range h.Ops {
		reached := d.reached(op, h)
		required := d.required(op, h, reached)

		missing := make([]string, 0, len(required))
		for req := range required {
			if _, ok := reached[req]; !ok {
				missing = append(missing, req)
			}
		}

		if len(missing) > 0 {
			slices.Sort(missing)
			violations = append(violations, Violation{
				Oracle: d.Name(),
				Detail: fmt.Sprintf("operation %s (@t=%d) from node %s missing for %s", op.Op, op.T, op.Node, strings.Join(missing, ", ")),
			})
		}
	}

	return violations
}

func (d deliveryOracle) reached(op Op, h History) map[string]struct{} {
	if d.Pattern == Direct {
		reached := make(map[string]struct{}, len(h.Nodes))
		reached[op.Node] = struct{}{}

		for _, del := range h.Deliveries {
			if del.Kind != artel.KindPush.String() || del.From != op.Node || del.Sent <= op.Seq || del.Err != "" {
				continue
			}
			reached[del.To] = struct{}{}
		}
		return reached
	}

	learnedAt := make(map[string]uint64, len(h.Nodes))
	learnedAt[op.Node] = op.Seq
	for _, del := range h.Deliveries {
		if del.Kind != artel.KindPush.String() {
			continue
		}
		if del.Err != "" {
			continue
		}
		if _, ok := learnedAt[del.From]; !ok {
			continue
		}
		if del.Sent <= learnedAt[del.From] {
			continue
		}

		if _, ok := learnedAt[del.To]; !ok {
			learnedAt[del.To] = del.Seq
		}
	}

	reached := make(map[string]struct{}, len(learnedAt))
	for k := range learnedAt {
		reached[k] = struct{}{}
	}

	return reached
}

func (d deliveryOracle) required(op Op, h History, reached map[string]struct{}) map[string]struct{} {
	alive := make(map[string]struct{}, len(h.Nodes))
	for _, n := range h.Nodes {
		alive[n] = struct{}{}
	}
	for _, n := range h.Crashed {
		delete(alive, n)
	}

	for r := range reached {
		if _, ok := alive[r]; ok {
			return alive
		}
	}

	return nil
}

// EventualDelivery checks that every accepted op reached the nodes it is owed
// to, judged from the delivery log alone: an op that reached at least one
// live node — its origin counts, if alive — is owed to every live node. The
// harness is CRDT-blind, so this is a structural check of the subject's
// dissemination — did carriers keep flowing after the op — not of what they
// carried. A carrier is a push the receiver accepted: pulls and acks carry no
// state, and a refused push delivered nothing. A violation is therefore
// always real: no carrier existed, so the update cannot have arrived.
// Silence proves nothing about content — a push the subject accepted and
// then ignored still counts — that is Convergence's and CounterSum's job. One
// violation per op, naming the origin, the op and every node missed.
func EventualDelivery(pattern Pattern) Oracle {
	return deliveryOracle{Pattern: pattern}
}

func findFirstLiveNode(obs []Observation, crashed map[string]struct{}) (Observation, bool) {
	var zero Observation
	for _, o := range obs {
		if _, ok := crashed[o.Node]; !ok {
			return o, true
		}
	}
	return zero, false
}

type noRefusalsOracle struct{}

var _ Oracle = (*noRefusalsOracle)(nil)

func (n noRefusalsOracle) Name() string {
	return "no_refusals"
}

func (n noRefusalsOracle) Check(h History, final []Observation) []Violation {
	if len(h.Restarted) > 0 {
		return []Violation{{
			Oracle: n.Name(),
			Detail: "oracle is not applicable, the run has restarts",
		}}
	}
	violations := make([]Violation, 0, len(h.Deliveries))
	for _, del := range h.Deliveries {
		if del.Err != "" {
			violations = append(violations, Violation{Oracle: n.Name(), Detail: fmt.Sprintf("node %s refused a %s from %s: %s", del.To, del.Kind, del.From, del.Err)})
		}
	}

	return violations
}

// NoRefusals checks that no receiver refused a message: every delivery on
// which Deliver returned an error — a gap in the sender's sequence, a delta
// the replica rejected, a payload it could not decode, an unknown sender — is
// a violation. It sees only the refusals a core returns from Deliver; a core
// that swallows them is invisible to it. A message that reaches a node that
// is down is a network loss, not a refusal. After a restart a refusal can be
// the first step of a legal repair, which the history cannot tell from a
// bug, so on a run with restarts the oracle reports itself not applicable
// instead of judging.
func NoRefusals() Oracle {
	return noRefusalsOracle{}
}

type quiescenceOracle struct {
	window Dur
}

var _ Oracle = (*quiescenceOracle)(nil)

func (q quiescenceOracle) Name() string {
	return "quiescence"
}

func (q quiescenceOracle) Check(h History, final []Observation) []Violation {
	if q.window <= 0 {
		return []Violation{{Oracle: q.Name(), Detail: fmt.Sprintf("window must be > 0, got: %d", q.window)}}
	}

	type direction struct {
		from string
		to   string
	}

	m := make(map[direction]int, len(h.Sends))
	keys := make([]direction, 0, len(h.Sends))

	crashed := make(map[string]struct{}, len(h.Crashed))
	for _, v := range h.Crashed {
		crashed[v] = struct{}{}
	}

	for _, s := range h.Sends {
		if s.T < h.End-q.window || s.T >= h.End || s.Kind != artel.KindPush.String() {
			continue
		}
		if _, ok := crashed[s.To]; ok {
			continue
		}

		dir := direction{from: s.From, to: s.To}
		if _, ok := m[dir]; !ok {
			keys = append(keys, dir)
		}
		m[dir]++
	}
	slices.SortFunc(keys, func(a, b direction) int {
		return cmp.Or(strings.Compare(a.from, b.from), strings.Compare(a.to, b.to))
	})

	violations := make([]Violation, 0, len(keys))
	for _, dir := range keys {
		violations = append(violations, Violation{
			Oracle: q.Name(),
			Detail: fmt.Sprintf("encountered %d pushes from %s to %s in the last %d ticks", m[dir], dir.from, dir.to, q.window),
		})
	}

	return violations
}

// Quiescence checks that a run ends quiet: once the cluster has converged, no
// node keeps pushing to a live peer. It counts the pushes sent in the last
// window ticks, [End − window, End), and reports one violation per sender and
// receiver with their number. Pulls and acks carry no state and are not
// counted; neither are pushes to a node dead at the end — retries its sender
// cannot know to stop. It catches a subject that converges but never falls
// silent, such as one resending what was already confirmed or relaying an
// update in a circle, which the outcome oracles cannot see. It is fair only
// when Settle leaves a correct subject time to converge and fall silent
// before the window opens, and when the window is longer than the longest
// legal pause between retries. A window that is not positive is reported.
func Quiescence(window Dur) Oracle {
	return quiescenceOracle{window: window}
}
