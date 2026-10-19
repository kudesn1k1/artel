package simtest

import (
	"container/heap"
	"errors"
	"fmt"
	"slices"

	"github.com/kudesn1k1/artel"
)

// Result is what Run returns: the trace, one observation per node taken
// after the run, and every violation the oracles reported.
type Result struct {
	Trace      Trace
	Final      []Observation
	Violations []Violation
}

var (
	errDropped = errors.New("failed to deliver: dropped")
	errAckLost = errors.New("failed to ack: lost")
	errDown    = errors.New("failed to deliver: down")
)

// drainCap bounds the events applied past Horizon+Settle: a core that keeps
// the network busy forever is a bug, not a slow settle.
const drainCap = 10_000

// Run simulates one scenario over a subject and returns the trace and the
// final observations. A malformed scenario panics: scenarios are a testing
// tool, and a bad one is a programmer error.
func Run(s Scenario, sub Subject, oracles ...Oracle) Result {
	validateScenario(s)
	r := newRun(s, sub, oracles...)
	r.loop()
	return r.observe()
}

// run is the state of one simulation: the virtual clock, the event queue,
// the nodes and the trace being written. Everything that happens goes
// through the queue — a core is only ever called from step.
type run struct {
	s          Scenario
	end        Dur // Horizon+Settle: no tick is scheduled at or after it
	ids        []string
	nodes      map[string]Node
	policy     faultPolicy
	q          eventHeap
	seq        uint64 // insertion counter: the tie-break at equal instants
	now        Dur
	trace      Trace
	oracles    []Oracle
	sub        Subject
	nodeStates map[string]*nodeRunState
}

type nodeRunState struct {
	incarnation int
	crashed     bool
	peers       []string
}

func newRun(s Scenario, sub Subject, oracles ...Oracle) *run {
	r := &run{
		s:          s,
		end:        s.Horizon + s.Settle,
		ids:        make([]string, s.Nodes),
		nodes:      make(map[string]Node, s.Nodes),
		policy:     newFaultPolicy(s.Seed, s.Faults),
		trace:      Trace{Events: []Event{}},
		oracles:    oracles,
		sub:        sub,
		nodeStates: make(map[string]*nodeRunState, s.Nodes),
	}
	g := buildNodeGraph(s)
	for i := range s.Nodes {
		id := nodeID(i)
		r.ids[i] = id
		peers := toPeers(g[i])
		r.nodeStates[id] = &nodeRunState{
			incarnation: 1,
			crashed:     false,
			peers:       peers,
		}
		r.nodes[id] = sub.NewNode(id, r.nodeStates[id].incarnation, slices.Clone(peers))
	}
	r.seed(s)

	return r
}

// crashes, restarts and the first tick of every node at t=0, then the scenario's ops.
func (r *run) seed(s Scenario) {
	for _, f := range s.Faults {
		if f.Kind != FaultCrash {
			continue
		}
		nid := nodeID(f.Node)
		r.push(queuedEvent{at: f.At, kind: EventCrash, node: nid})
		if f.Until <= s.Horizon {
			r.push(queuedEvent{at: f.Until, kind: EventRestart, node: nid})
		}
	}

	for _, id := range r.ids {
		r.push(queuedEvent{at: 0, kind: EventTick, node: id, incarnation: 1})
	}
	for _, op := range s.Ops {
		r.push(queuedEvent{at: op.At, kind: EventOp, node: r.ids[op.Node], op: op.Op})
	}
}

// push schedules an event, stamping it with the next insertion number.
func (r *run) push(e queuedEvent) {
	e.seq = r.seq
	r.seq++
	heap.Push(&r.q, e)
}

func (r *run) loop() {
	drained := 0
	for r.q.Len() > 0 {
		e := heap.Pop(&r.q).(queuedEvent)
		r.now = e.at
		if r.now > r.end {
			drained++
			if drained > drainCap {
				panic("simtest: core does not settle")
			}
		}
		r.step(e)
	}
}

// step applies one event: records its row, calls into the node and
// schedules the consequences.
func (r *run) step(e queuedEvent) {
	node := r.nodes[e.node]
	nodeState := r.nodeStates[e.node]

	if (e.kind == EventTick || e.kind == EventSendResult) && nodeState.incarnation != e.incarnation {
		return
	}

	if nodeState.crashed && e.kind != EventRestart {
		switch e.kind {
		case EventDeliver:
			row := msgRow(EventDrop, r.now, e.peer, e.node, e.msg, e.sent)
			row.Err = "down"
			r.trace.add(row)

			if e.reports {
				r.push(resultAt(r.now, e.peer, e.node, e.msg, errDown, e.sent, e.incarnation))
			}
		case EventOp:
			row := toEvent(e)
			row.Err = "node down"
			r.trace.add(row)
		}
		return
	}

	row := r.trace.add(toEvent(e))

	switch e.kind {
	case EventTick:
		r.send(e.node, node.Core().Tick())
		if r.now+r.s.Interval < r.end {
			r.push(queuedEvent{at: r.now + r.s.Interval, kind: EventTick, node: e.node, incarnation: e.incarnation})
		}
	case EventDeliver:
		envs, deliverErr := node.Core().Deliver(e.msg)
		if deliverErr != nil {
			r.trace.Events[row].Err = deliverErr.Error()
		}
		r.send(e.node, envs)
		if e.reports {
			// The report carries what the receiver answered. A lost ack
			// turns only a success into a failure: a refusal confirms
			// nothing, so there is no ack of it to lose.
			err := deliverErr
			if err == nil && !e.acked {
				err = errAckLost
			}
			r.push(resultAt(r.now, e.peer, e.node, e.msg, err, e.sent, e.incarnation))
		}
	case EventSendResult:
		node.Core().SendResult(e.peer, e.msg.Kind, e.err)
	case EventOp:
		if err := node.Apply(e.op); err != nil {
			r.trace.Events[row].Err = err.Error()
		}
	case EventCrash:
		nodeState.crashed = true
		r.trace.Events[row].Inc = nodeState.incarnation
	case EventRestart:
		nodeState.incarnation++
		nodeState.crashed = false
		r.nodes[e.node] = r.sub.NewNode(e.node, nodeState.incarnation, slices.Clone(nodeState.peers))
		r.trace.Events[row].Inc = nodeState.incarnation
		if r.now < r.end {
			r.push(queuedEvent{at: r.now, kind: EventTick, node: e.node, incarnation: nodeState.incarnation})
		}
	}
}

// send records the envelopes a core emitted and hands each to the fault
// policy: a delivered copy becomes a deliver event; a lost one leaves a drop
// row and a fast-fail result at now+1.
func (r *run) send(from string, envs []artel.Envelope) {
	inc := r.nodeStates[from].incarnation
	for _, env := range envs {
		idx := r.trace.add(sendMsgRow(EventSend, r.now, from, env.To, env.Msg))
		seq := uint64(idx)

		earlyTransportReturn := decision(r.policy.rng, r.s.AsyncDeliveryP)

		fates := r.policy.fate(from, env.To, env.Msg.Kind, r.now)
		if len(fates) > 1 {
			r.trace.add(msgRow(EventDup, r.now, from, env.To, env.Msg, seq))
		}
		for i, f := range fates {
			if f.delivered {
				r.push(queuedEvent{
					at:          r.now + max(1, f.delay),
					kind:        EventDeliver,
					node:        env.To,
					peer:        from,
					msg:         env.Msg,
					acked:       f.acked,
					reports:     i == 0 && !earlyTransportReturn, // one outcome per send, even when duplicated
					sent:        seq,
					incarnation: inc,
				})
				continue
			}
			r.trace.add(msgRow(EventDrop, r.now, from, env.To, env.Msg, seq))
			if earlyTransportReturn {
				continue
			}

			var err error
			if !f.acked {
				err = errDropped
			}
			r.push(resultAt(r.now+1, from, env.To, env.Msg, err, seq, inc))
		}

		if earlyTransportReturn {
			r.push(resultAt(r.now+1, from, env.To, env.Msg, nil, seq, inc))
		}
	}
}

// observe runs after the queue is empty: every node is observed at the latter
// of Horizon+Settle and the last applied event.
func (r *run) observe() Result {
	at := max(r.end, r.now)
	final := make([]Observation, 0, len(r.ids))
	for _, id := range r.ids {
		final = append(final, r.nodes[id].Observe())
		r.trace.add(Event{T: at, Kind: EventObserve, Node: id})
	}

	history := r.trace.History()
	var violations []Violation
	for _, o := range r.oracles {
		v := o.Check(history, final)
		violations = append(violations, v...)
	}

	return Result{Trace: r.trace, Final: final, Violations: violations}
}

func validateScenario(s Scenario) {
	if s.Interval <= 0 {
		panic("simtest: scenario interval must be > 0")
	}
	if s.Nodes <= 0 {
		panic("simtest: scenario nodes must be > 0")
	}

	if !(s.AsyncDeliveryP >= 0 && s.AsyncDeliveryP <= 1) {
		panic("simtest: scenario async delivery p must be in range [0, 1]")
	}

	for _, op := range s.Ops {
		if op.Node < 0 || op.Node >= s.Nodes {
			panic("simtest: op node out of range")
		}
		if op.At > s.Horizon {
			panic("simtest: op at out of range")
		}
	}
	for _, e := range s.Topology {
		if e[0] >= s.Nodes || e[1] >= s.Nodes || e[0] < 0 || e[1] < 0 {
			panic("simtest: topology node out of range")
		}
	}

	for _, f := range s.Faults {
		if f.MaxD < f.MinD {
			panic("simtest: fault MaxD < MinD")
		}
		if f.MinD < 0 {
			panic("simtest: fault MinD < 0")
		}
		if f.P < 0 || f.P > 1 {
			panic("simtest: fault probability out of [0,1] range")
		}
		if !f.Kind.IsValid() {
			panic("simtest: invalid fault kind")
		}
		if f.Kind == FaultCrash && (f.Node < 0 || f.Node >= s.Nodes) {
			panic("simtest: invalid fault node")
		}
		if f.Kind == FaultCrash && (f.At < 0 || f.At >= f.Until || f.At >= s.Horizon) {
			panic("simtest: crash window out of range")
		}
	}
	for i, a := range s.Faults {
		for _, b := range s.Faults[i+1:] {
			if crashWindowsMeet(a, b) {
				panic("simtest: crash windows of one node meet")
			}
		}
	}
}

// queuedEvent is a scheduled step. It is a tagged union by kind: which of
// the fields below matter depends on it.
type queuedEvent struct {
	at   Dur
	seq  uint64
	kind EventKind
	node string // whose history the event lives in (see Event)

	// send, deliver, sendresult
	peer string
	msg  artel.Message

	// deliver
	acked   bool // the sender will learn ok (false: the ack is lost → err)
	reports bool // this copy reports the outcome (only the first of duplicates)

	// sendresult
	err error

	// deliver, sendresult
	sent uint64

	// op
	op string

	incarnation int
}

// resultAt is the sender learning the outcome of one send.
func resultAt(at Dur, sender, peer string, msg artel.Message, err error, sent uint64, inc int) queuedEvent {
	return queuedEvent{at: at, kind: EventSendResult, node: sender, peer: peer, msg: msg, err: err, sent: sent, incarnation: inc}
}

// sendMsgRow is a trace row carrying a message's kind, size and header.
func sendMsgRow(kind EventKind, at Dur, node, peer string, msg artel.Message) Event {
	return Event{
		T: at, Kind: kind, Node: node, Peer: peer, MsgKind: msg.Kind.String(), Size: len(msg.Payload),
		Epoch: msg.Epoch, PeerEpoch: msg.PeerEpoch, Lo: msg.Lo, Hi: msg.Hi,
	}
}

// msgRow is a trace row about one message, seen from node's side.
func msgRow(kind EventKind, at Dur, node, peer string, msg artel.Message, sent uint64) Event {
	e := sendMsgRow(kind, at, node, peer, msg)
	e.Sent = sent
	return e
}

// toEvent projects a queued event onto its trace row.
func toEvent(q queuedEvent) Event {
	var e Event
	switch q.kind {
	case EventSend:
		e = sendMsgRow(q.kind, q.at, q.node, q.peer, q.msg)
	case EventDeliver, EventSendResult:
		e = msgRow(q.kind, q.at, q.node, q.peer, q.msg, q.sent)
	case EventOp:
		e = Event{T: q.at, Kind: q.kind, Node: q.node, Op: q.op}
	case EventCrash, EventRestart:
		e = Event{T: q.at, Kind: q.kind, Node: q.node, Inc: q.incarnation}
	default:
		e = Event{T: q.at, Kind: q.kind, Node: q.node}
	}
	if q.err != nil {
		e.Err = q.err.Error()
	}
	return e
}

func buildNodeGraph(s Scenario) [][]int {
	g := make([][]int, s.Nodes)

	for _, e := range s.Topology {
		a, b := e[0], e[1]
		g[a] = append(g[a], b)
		g[b] = append(g[b], a)
	}

	for i := range g {
		slices.Sort(g[i])
	}

	return g
}

func toPeers(nodes []int) []string {
	peers := make([]string, len(nodes))
	for i, n := range nodes {
		peers[i] = nodeID(n)
	}
	return peers
}

func nodeID(node int) string {
	return fmt.Sprintf("n%d", node)
}

func replicaID(id string, incarnation int) string {
	return fmt.Sprintf("%s#%d", id, incarnation)
}

type eventHeap []queuedEvent

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at == h[j].at {
		return h[i].seq < h[j].seq
	}
	return h[i].at < h[j].at
}
func (h eventHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *eventHeap) Push(x any) {
	*h = append(*h, x.(queuedEvent))
}
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

var _ heap.Interface = (*eventHeap)(nil)
