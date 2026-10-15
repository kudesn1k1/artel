package simtest

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/kudesn1k1/artel"
)

// Trust tests for the DES scheduler: a zero-CRDT fixture and
// hand-computed expected traces. The tables below are NORMATIVE — they pin
// the event semantics from the plan: first tick of every node at t=0 and
// every Interval after; ideal network (Task 3) delivers with a fixed delay
// of 1; a successful delivery schedules SendResult(ok) to the sender at the
// same instant (later seq); at equal instants events apply in scheduling
// order (node 0 before node 1, scenario ops in list order); every row about
// a message (deliver, drop, dup, sendresult) names its send row in Sent;
// after Horizon+Settle the queue is drained, then every node is observed.

// pingCore: on every Tick sends one ping (KindPush) to every peer; Deliver
// counts pings; SendResult only counts outcomes (a fire-and-forget core).
// With sized set, the k-th ping carries a k-byte payload, so Event.Size
// becomes a message identity in the trace (anomaly tests: reorder, bounds).
// With header set, every ping carries a protocol-shaped header: Epoch is the
// node's incarnation, PeerEpoch the epoch last heard from that peer, and
// [Lo, Hi) counts the pings this node has sent that peer, so every header
// field is non-zero from the second ping on.
type pingCore struct {
	self   string
	peers  []string
	sized  bool
	kind   artel.Kind // what the pings are sent as (zero = KindPush)
	header bool
	inc    int
	sentTo map[string]uint64
	heard  map[string]uint64
	sent   int
	pings  int
	oks    int
	errs   int
	// resultKinds records the Kind reported by every SendResult call, so a
	// test can check that a failed pull is reported as a pull.
	resultKinds []artel.Kind
}

func (c *pingCore) Tick() []artel.Envelope {
	out := make([]artel.Envelope, 0, len(c.peers))
	for _, p := range c.peers {
		msg := artel.Message{From: c.self, Kind: c.kind}
		if c.sized {
			c.sent++
			msg.Payload = make([]byte, c.sent)
		}
		if c.header {
			c.sentTo[p]++
			msg.Epoch, msg.PeerEpoch = uint64(c.inc), c.heard[p]
			msg.Lo, msg.Hi = c.sentTo[p]-1, c.sentTo[p]
		}
		out = append(out, artel.Envelope{To: p, Msg: msg})
	}
	return out
}

func (c *pingCore) Deliver(m artel.Message) ([]artel.Envelope, error) {
	c.pings++
	if c.header {
		c.heard[m.From] = m.Epoch
	}
	return nil, nil
}

func (c *pingCore) SendResult(_ string, kind artel.Kind, err error) {
	c.resultKinds = append(c.resultKinds, kind)
	if err != nil {
		c.errs++
	} else {
		c.oks++
	}
}

type pingNode struct {
	core *pingCore
	ops  int
}

func (n *pingNode) Core() artel.Core { return n.core }

func (n *pingNode) Apply(string) error { n.ops++; return nil }

func (n *pingNode) Observe() Observation {
	s := fmt.Sprintf("pings:%d ops:%d", n.core.pings, n.ops)
	return Observation{Node: n.core.self, State: []byte(s), Value: s}
}

// pingSubject keeps every node it creates (creation order, n0 first) so
// tests can read core counters after Run.
type pingSubject struct {
	sized  bool
	header bool
	kind   artel.Kind
	nodes  []*pingNode
}

func (s *pingSubject) NewNode(id string, inc int, peers []string) Node {
	n := &pingNode{core: &pingCore{
		self: id, peers: peers, sized: s.sized, kind: s.kind,
		header: s.header, inc: inc, sentTo: map[string]uint64{}, heard: map[string]uint64{},
	}}
	s.nodes = append(s.nodes, n)
	return n
}

// expectTrace numbers the rows and compares, reporting the first divergence.
func expectTrace(t *testing.T, got []Event, want []Event) {
	t.Helper()
	for i := range want {
		want[i].Seq = uint64(i)
	}
	for i := 0; i < len(got) && i < len(want); i++ {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("trace diverges at row %d:\n got  %+v\n want %+v", i, got[i], want[i])
		}
	}
	if len(got) != len(want) {
		t.Fatalf("trace has %d events, want %d (first %d rows match)", len(got), len(want), min(len(got), len(want)))
	}
}

func TestRunTraceTableOnAnIdealNetwork(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Settle: 0}
	res := Run(s, &pingSubject{})

	var want []Event
	for _, tick := range []Dur{0, 10, 20} {
		base := uint64(len(want)) // the block's first row; sends are base+1 and base+3
		want = append(want,
			Event{T: tick, Kind: EventTick, Node: "n0"},
			Event{T: tick, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
			Event{T: tick, Kind: EventTick, Node: "n1"},
			Event{T: tick, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
			// node n0's ping was scheduled first, so it is delivered first;
			// each delivery schedules the sender's ok at the same instant.
			Event{T: tick + 1, Kind: EventDeliver, Node: "n1", Peer: "n0", MsgKind: "push", Sent: base + 1},
			Event{T: tick + 1, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "push", Sent: base + 3},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push", Sent: base + 1},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "push", Sent: base + 3},
		)
	}
	want = append(want,
		Event{T: 25, Kind: EventObserve, Node: "n0"},
		Event{T: 25, Kind: EventObserve, Node: "n1"},
	)
	expectTrace(t, res.Trace.Events, want)

	if len(res.Final) != 2 {
		t.Fatalf("Final has %d observations, want 2", len(res.Final))
	}
	for i, o := range res.Final {
		if o.Value != "pings:3 ops:0" {
			t.Fatalf("node %d observed %q, want \"pings:3 ops:0\"", i, o.Value)
		}
	}
	if len(res.Violations) != 0 {
		t.Fatalf("no oracles were attached, yet Violations=%v", res.Violations)
	}
}

// errCore refuses every message it is handed.
type errCore struct{ pingCore }

func (c *errCore) Deliver(artel.Message) ([]artel.Envelope, error) {
	c.pings++
	return nil, errors.New("refused")
}

type errNode struct{ core *errCore }

func (n *errNode) Core() artel.Core { return n.core }

func (n *errNode) Apply(string) error { return nil }

func (n *errNode) Observe() Observation {
	s := fmt.Sprintf("pings:%d", n.core.pings)
	return Observation{Node: n.core.self, State: []byte(s), Value: s}
}

type errSubject struct{ nodes []*errNode }

func (s *errSubject) NewNode(id string, _ int, peers []string) Node {
	n := &errNode{core: &errCore{pingCore{self: id, peers: peers}}}
	s.nodes = append(s.nodes, n)
	return n
}

// A core's refusal is part of the record: the deliver row carries the error,
// and since here the sender learns what the receiver answered, so does the
// sender's result. The rest of the trace is the ideal network's.
func TestRunRecordsARefusedDelivery(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Settle: 0}
	sub := &errSubject{}
	res := Run(s, sub)

	var want []Event
	for _, tick := range []Dur{0, 10, 20} {
		base := uint64(len(want))
		want = append(want,
			Event{T: tick, Kind: EventTick, Node: "n0"},
			Event{T: tick, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
			Event{T: tick, Kind: EventTick, Node: "n1"},
			Event{T: tick, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
			Event{T: tick + 1, Kind: EventDeliver, Node: "n1", Peer: "n0", MsgKind: "push", Sent: base + 1, Err: "refused"},
			Event{T: tick + 1, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "push", Sent: base + 3, Err: "refused"},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push", Sent: base + 1, Err: "refused"},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "push", Sent: base + 3, Err: "refused"},
		)
	}
	want = append(want,
		Event{T: 25, Kind: EventObserve, Node: "n0"},
		Event{T: 25, Kind: EventObserve, Node: "n1"},
	)
	expectTrace(t, res.Trace.Events, want)

	for _, n := range sub.nodes {
		if n.core.pings != 3 || n.core.errs != 3 || n.core.oks != 0 {
			t.Fatalf("%s: pings=%d errs=%d oks=%d, want 3 refused deliveries and 3 failed results",
				n.core.self, n.core.pings, n.core.errs, n.core.oks)
		}
	}
}

// A lost ack is the loss of a confirmation, and a refusal confirms nothing:
// under an ack that is always lost, the sender still learns the refusal.
func TestRunLosesNoAckOfARefusal(t *testing.T) {
	s := Scenario{
		Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 5, Settle: 0,
		Faults: []FaultEntry{{At: 0, Until: 5, Kind: FaultAckLost, P: 1}},
	}
	res := Run(s, &errSubject{})

	results := 0
	for _, e := range res.Trace.Events {
		if e.Kind != EventSendResult {
			continue
		}
		results++
		if e.Err != "refused" {
			t.Fatalf("the sender learned %q, want the refusal: %+v", e.Err, e)
		}
	}
	if results != 2 {
		t.Fatalf("%d send results, want 2 (one per node)", results)
	}
}

func TestRunIsDeterministic(t *testing.T) {
	s := Scenario{
		Seed:     9,
		Nodes:    3,
		Topology: FullMesh(3),
		Interval: 7,
		Horizon:  50,
		Settle:   20,
		Ops: []OpEntry{
			{At: 5, Node: 1, Op: "noop"},
			{At: 5, Node: 0, Op: "noop"}, // same instant: list order must hold
			{At: 33, Node: 2, Op: "noop"},
		},
	}
	a := Run(s, &pingSubject{})
	b := Run(s, &pingSubject{})
	if !reflect.DeepEqual(a.Trace.Events, b.Trace.Events) {
		t.Fatal("two runs of one scenario produced different traces")
	}
	if !reflect.DeepEqual(a.Final, b.Final) {
		t.Fatalf("two runs of one scenario observed different finals: %v vs %v", a.Final, b.Final)
	}
}

func TestRunAppliesOpsOnSchedule(t *testing.T) {
	s := Scenario{
		Seed:     1,
		Nodes:    2,
		Topology: FullMesh(2),
		Interval: 10,
		Horizon:  12,
		Settle:   0,
		Ops:      []OpEntry{{At: 5, Node: 1, Op: "noop"}},
	}
	res := Run(s, &pingSubject{})

	var ops []Event
	for _, e := range res.Trace.Events {
		if e.Kind == EventOp {
			ops = append(ops, e)
		}
	}
	want := Event{T: 5, Seq: ops[0].Seq, Kind: EventOp, Node: "n1", Op: "noop"}
	if len(ops) != 1 || !reflect.DeepEqual(ops[0], want) {
		t.Fatalf("op events %+v, want exactly one %+v", ops, want)
	}
	if res.Final[0].Value != "pings:2 ops:0" || res.Final[1].Value != "pings:2 ops:1" {
		t.Fatalf("finals %q / %q, want \"pings:2 ops:0\" / \"pings:2 ops:1\"",
			res.Final[0].Value, res.Final[1].Value)
	}
}

// Scenarios are a testing tool: a malformed one is a programmer error and
// panics with a message, mirroring GenScenario's profile validation.
func TestRunRejectsAnInvalidScenario(t *testing.T) {
	cases := map[string]Scenario{
		"op beyond horizon": {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Ops: []OpEntry{{At: 30, Node: 0, Op: "noop"}}},
		// settle is a quiet window: ops end at Horizon, not at Horizon+Settle.
		"op during settle":       {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Settle: 10, Ops: []OpEntry{{At: 30, Node: 0, Op: "noop"}}},
		"op node out of range":   {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Ops: []OpEntry{{At: 5, Node: 5, Op: "noop"}}},
		"op node == Nodes":       {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Ops: []OpEntry{{At: 5, Node: 2, Op: "noop"}}},
		"op node negative":       {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Ops: []OpEntry{{At: 5, Node: -1, Op: "noop"}}},
		"topology node == Nodes": {Seed: 1, Nodes: 2, Interval: 10, Horizon: 25, Topology: [][2]int{{0, 2}}},
		"topology node negative": {Seed: 1, Nodes: 2, Interval: 10, Horizon: 25, Topology: [][2]int{{-1, 1}}},
		"no nodes":               {Seed: 1, Nodes: 0, Topology: FullMesh(0), Interval: 10, Horizon: 25},
		"no interval":            {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 0, Horizon: 25},
		// Fault windows are validated up front too: a bad one would otherwise
		// surface as a cryptic rand panic mid-run, or silently never apply.
		"fault MaxD < MinD":    {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Faults: []FaultEntry{{At: 0, Until: 10, Kind: FaultDelay, MinD: 5, MaxD: 3}}},
		"fault negative MinD":  {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Faults: []FaultEntry{{At: 0, Until: 10, Kind: FaultDelay, MinD: -1, MaxD: 3}}},
		"fault P out of [0,1]": {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Faults: []FaultEntry{{At: 0, Until: 10, Kind: FaultDrop, P: 1.5}}},
		"fault unknown kind":   {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Faults: []FaultEntry{{At: 0, Until: 10, Kind: FaultKind("fog")}}},
		// NaN slips past p < 0 || p > 1; the bounds have to be stated the other way.
		"async delivery P below 0": {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, AsyncDeliveryP: -0.1},
		"async delivery P above 1": {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, AsyncDeliveryP: 1.1},
		"async delivery P NaN":     {Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, AsyncDeliveryP: math.NaN()},
		// A crash window names a node, starts inside the active phase and ends
		// after it starts. One node's windows keep apart: otherwise the node
		// would go down while already down, or live for no instant at all.
		"crash node negative":   crashScenario(FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: -1}),
		"crash node == Nodes":   crashScenario(FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: 2}),
		"crash empty window":    crashScenario(FaultEntry{At: 10, Until: 10, Kind: FaultCrash, Node: 1}),
		"crash reversed window": crashScenario(FaultEntry{At: 10, Until: 5, Kind: FaultCrash, Node: 1}),
		"crash at the horizon":  crashScenario(FaultEntry{At: 25, Until: 30, Kind: FaultCrash, Node: 1}),
		"crash before zero":     crashScenario(FaultEntry{At: -1, Until: 5, Kind: FaultCrash, Node: 1}),
		"crash windows overlap": crashScenario(
			FaultEntry{At: 5, Until: 15, Kind: FaultCrash, Node: 1},
			FaultEntry{At: 10, Until: 20, Kind: FaultCrash, Node: 1}),
		"crash windows touch": crashScenario(
			FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: 1},
			FaultEntry{At: 10, Until: 20, Kind: FaultCrash, Node: 1}),
		"crash windows touch, the later listed first": crashScenario(
			FaultEntry{At: 10, Until: 20, Kind: FaultCrash, Node: 1},
			FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: 1}),
		"crash window after a death": crashScenario(
			FaultEntry{At: 5, Until: 26, Kind: FaultCrash, Node: 1},
			FaultEntry{At: 10, Until: 15, Kind: FaultCrash, Node: 1}),
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				// Validation panics with a message; a stray runtime panic
				// (index out of range, a bad rand argument) is not validation.
				msg, _ := recover().(string)
				if !strings.HasPrefix(msg, "simtest:") {
					t.Fatalf("Run did not reject a scenario with %s by validation: %v", name, msg)
				}
			}()
			Run(s, &pingSubject{})
		})
	}
}

func crashScenario(faults ...FaultEntry) Scenario {
	return Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 25, Settle: 10, Faults: faults}
}

// The crash checks are the only fault checks tied to the horizon: other
// windows may still reach past it. Windows that are merely close are fine —
// one node's an instant apart, two nodes' touching — and so is a restart
// exactly at the horizon or a death window reaching far beyond it.
func TestRunAcceptsCrashWindowsThatKeepApart(t *testing.T) {
	cases := map[string]Scenario{
		"one node, an instant apart": crashScenario(
			FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: 1},
			FaultEntry{At: 11, Until: 20, Kind: FaultCrash, Node: 1}),
		"two nodes, touching": crashScenario(
			FaultEntry{At: 5, Until: 10, Kind: FaultCrash, Node: 0},
			FaultEntry{At: 10, Until: 20, Kind: FaultCrash, Node: 1}),
		"a restart at the horizon":       crashScenario(FaultEntry{At: 5, Until: 25, Kind: FaultCrash, Node: 1}),
		"a death far past the horizon":   crashScenario(FaultEntry{At: 5, Until: 1000, Kind: FaultCrash, Node: 1}),
		"a drop window past the horizon": crashScenario(FaultEntry{At: 20, Until: 500, Kind: FaultDrop, P: 1}),
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("Run rejected a scenario with %s: %v", name, r)
				}
			}()
			Run(s, &pingSubject{})
		})
	}
}

// echoCore answers every delivered ping with a ping back to its sender, up to
// budget replies (budget < 0 = unbounded). On an ideal network this is the
// only way to keep the queue busy past Horizon+Settle, which is exactly what
// the drain phase exists for.
type echoCore struct {
	pingCore
	budget int
}

func (c *echoCore) Deliver(m artel.Message) ([]artel.Envelope, error) {
	c.pings++
	if c.budget == 0 {
		return nil, nil
	}
	if c.budget > 0 {
		c.budget--
	}
	return []artel.Envelope{{To: m.From, Msg: artel.Message{From: c.self, Kind: artel.KindPush}}}, nil
}

type echoNode struct{ core *echoCore }

func (n *echoNode) Core() artel.Core { return n.core }

func (n *echoNode) Apply(string) error { return nil }

func (n *echoNode) Observe() Observation {
	s := fmt.Sprintf("pings:%d ops:0", n.core.pings)
	return Observation{Node: n.core.self, State: []byte(s), Value: s}
}

type echoSubject struct{ budget int }

func (e echoSubject) NewNode(id string, _ int, peers []string) Node {
	return &echoNode{core: &echoCore{pingCore: pingCore{self: id, peers: peers}, budget: e.budget}}
}

func requireMonotoneT(t *testing.T, events []Event) {
	t.Helper()
	for i := 1; i < len(events); i++ {
		if events[i].T < events[i-1].T {
			t.Fatalf("trace time goes backwards at row %d: %+v after %+v", i, events[i], events[i-1])
		}
	}
}

// Drain: a message chain that outlives Horizon+Settle is still applied
// (cutting the queue by time would turn a delay into a silent loss), no new
// ticks are scheduled, and observation happens after the last applied event.
func TestRunDrainsTheQueueAfterSettle(t *testing.T) {
	// One tick at t=0 (0+10 < 5 fails), then 8 replies per node: the last
	// deliveries land at t=9, well past Horizon+Settle=5.
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 5, Settle: 0}
	res := Run(s, echoSubject{budget: 8})

	ticks, late := 0, 0
	for _, e := range res.Trace.Events {
		switch {
		case e.Kind == EventTick:
			ticks++
		case e.Kind == EventDeliver && e.T > 5:
			late++
		}
	}
	if ticks != 2 {
		t.Fatalf("%d ticks, want 2 (one per node at t=0, none during drain)", ticks)
	}
	if late == 0 {
		t.Fatal("no delivery was applied after Horizon+Settle: the queue was cut, not drained")
	}
	requireMonotoneT(t, res.Trace.Events)

	n := len(res.Trace.Events)
	last := res.Trace.Events[n-2:]
	if last[0].Kind != EventObserve || last[1].Kind != EventObserve || last[0].T != 9 || last[1].T != 9 {
		t.Fatalf("trace must end with both observations at t=9 (last applied event), got %+v", last)
	}
	for i, o := range res.Final {
		if o.Value != "pings:9 ops:0" {
			t.Fatalf("node %d observed %q, want \"pings:9 ops:0\"", i, o.Value)
		}
	}
}

func TestRunPanicsWhenTheCoreNeverSettles(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("an unbounded ping-pong past Horizon+Settle must trip the drain cap")
		}
	}()
	Run(Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 5, Settle: 0}, echoSubject{budget: -1})
}
