package simtest

import (
	"math/rand/v2"
	"reflect"
	"testing"
)

// Trust tests for crash windows: a node goes down for [At, Until) and comes
// back at Until as a new incarnation, or stays dead when Until lies past the
// horizon. Hand-computed traces over the zero-CRDT ping fixture pin the
// semantics, and a generated mix checks the same rules everywhere:
//
//   - at any instant a crash or restart row comes before everything else, so
//     at At the node is already down and at Until it is already up;
//   - a down node does nothing: its ticks and the reports of its sends vanish
//     without a row, an op on it is a row with Err "node down" and is not
//     accepted, and a message reaching it is a drop row with Err "down" at
//     arrival — the sender learns err then, if its report rides back with
//     the answer;
//   - a restart is a fresh node from the subject with the incarnation bumped,
//     ticking at once; messages still in the network reach it;
//   - a report belongs to the incarnation that sent the message: one that
//     died never hands its reports to its successor.
//
// The ping subject keeps every incarnation it builds, so a test can check
// that each event reached exactly the incarnation that was up when it
// happened.

// incarnation finds the node the subject built for id's inc-th life.
func incarnation(t *testing.T, sub *pingSubject, id string, inc int) *pingNode {
	t.Helper()
	for _, n := range sub.nodes {
		if n.core.self == id && n.core.inc == inc {
			return n
		}
	}
	t.Fatalf("the subject never built %s incarnation %d", id, inc)
	return nil
}

// life is the span of trace rows [from, to) in which one incarnation was up.
type life struct {
	node     string
	inc      int
	from, to uint64
}

// lives reads every incarnation's life off the lifecycle rows: incarnation 1
// is up from the first row, a crash ends a life, a restart begins the next.
func lives(t *testing.T, events []Event, nodes int) []life {
	t.Helper()
	up := make(map[string]life, nodes)
	for i := range nodes {
		up[nodeID(i)] = life{node: nodeID(i), inc: 1}
	}
	var out []life
	for _, e := range events {
		switch e.Kind {
		case EventCrash:
			l, ok := up[e.Node]
			if !ok {
				t.Fatalf("row %d crashes %s, which is already down", e.Seq, e.Node)
			}
			l.to = e.Seq
			out = append(out, l)
			delete(up, e.Node)
		case EventRestart:
			up[e.Node] = life{node: e.Node, inc: e.Inc, from: e.Seq}
		}
	}
	for i := range nodes {
		if l, ok := up[nodeID(i)]; ok {
			l.to = uint64(len(events))
			out = append(out, l)
		}
	}
	return out
}

// requireDownIsSilent checks the lifecycle rows and what happens around them:
// a crash takes down a node that is up and names the incarnation that dies, a
// restart brings up a node that is down and names the next incarnation, and
// while a node is down it has no tick, send, verdict, delivery or report row,
// every op on it is refused as "node down", and only messages reaching it are
// dropped as "down".
func requireDownIsSilent(t *testing.T, events []Event) {
	t.Helper()
	down := map[string]bool{}
	inc := map[string]int{}
	for _, e := range events {
		current := max(inc[e.Node], 1)
		switch e.Kind {
		case EventCrash:
			if down[e.Node] || e.Inc != current {
				t.Fatalf("row %d crashes %s incarnation %d; it is down=%v at incarnation %d", e.Seq, e.Node, e.Inc, down[e.Node], current)
			}
			down[e.Node] = true
		case EventRestart:
			if !down[e.Node] || e.Inc != current+1 {
				t.Fatalf("row %d restarts %s as incarnation %d; it is down=%v at incarnation %d", e.Seq, e.Node, e.Inc, down[e.Node], current)
			}
			down[e.Node], inc[e.Node] = false, e.Inc
		case EventTick, EventSend, EventDup, EventDeliver, EventSendResult:
			if down[e.Node] {
				t.Fatalf("row %d (%s) belongs to %s while it is down: %+v", e.Seq, e.Kind, e.Node, e)
			}
		case EventOp:
			if down[e.Node] != (e.Err == "node down") {
				t.Fatalf("row %d: an op on %s with down=%v has Err %q", e.Seq, e.Node, down[e.Node], e.Err)
			}
		case EventDrop:
			switch {
			case e.Err == "down" && !down[e.Peer]:
				t.Fatalf("row %d drops a message as \"down\" at %s, which is up", e.Seq, e.Peer)
			case e.Err == "" && down[e.Node]:
				t.Fatalf("row %d: the network dropped a message %s sent while down", e.Seq, e.Node)
			case e.Err != "" && e.Err != "down":
				t.Fatalf("row %d: a drop with Err %q", e.Seq, e.Err)
			}
		}
	}
}

// requireEveryEventReachesItsIncarnation checks that the subject built one
// node per life, with that life's incarnation, and that each one received
// exactly the deliveries, reports and accepted ops of its own life.
func requireEveryEventReachesItsIncarnation(t *testing.T, events []Event, sub *pingSubject, nodes int) {
	t.Helper()
	ls := lives(t, events, nodes)
	if len(sub.nodes) != len(ls) {
		t.Fatalf("the trace shows %d lives, the subject built %d nodes", len(ls), len(sub.nodes))
	}
	for _, l := range ls {
		var pings, reports, ops int
		for _, e := range events[l.from:l.to] {
			if e.Node != l.node {
				continue
			}
			switch {
			case e.Kind == EventDeliver:
				pings++
			case e.Kind == EventSendResult:
				reports++
			case e.Kind == EventOp && e.Err == "":
				ops++
			}
		}
		n := incarnation(t, sub, l.node, l.inc)
		if n.core.pings != pings || n.core.oks+n.core.errs != reports || n.ops != ops {
			t.Fatalf("%s incarnation %d (rows %d..%d): pings=%d reports=%d ops=%d, its life in the trace has %d, %d, %d",
				l.node, l.inc, l.from, l.to, n.core.pings, n.core.oks+n.core.errs, n.ops, pings, reports, ops)
		}
	}
}

// sendRow is the send row of from's message to "to" at instant at.
func sendRow(t *testing.T, events []Event, at Dur, from, to string) Event {
	t.Helper()
	for _, e := range events {
		if e.Kind == EventSend && e.T == at && e.Node == from && e.Peer == to {
			return e
		}
	}
	t.Fatalf("no send %s→%s at t=%d", from, to, at)
	return Event{}
}

func rowsAbout(events []Event, kind EventKind, sent uint64) []Event {
	var out []Event
	for _, e := range events {
		if e.Kind == kind && e.Sent == sent {
			out = append(out, e)
		}
	}
	return out
}

// n1 is down for [7, 12): its tick at 10 never happens, the ping n0 sends at
// 10 finds nobody at 11, and at 12 the subject builds incarnation 2, which
// ticks at once and keeps its own phase after that.
func TestCrashAndRestartTraceTable(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 12, Settle: 8,
		Faults: []FaultEntry{{At: 7, Until: 12, Kind: FaultCrash, Node: 1}}}
	sub := &pingSubject{}
	res := Run(s, sub)

	var want []Event
	for _, tick := range []Dur{0, 5} {
		want = append(want,
			Event{T: tick, Kind: EventTick, Node: "n0"},
			Event{T: tick, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
			Event{T: tick, Kind: EventTick, Node: "n1"},
			Event{T: tick, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
			Event{T: tick + 1, Kind: EventDeliver, Node: "n1", Peer: "n0", MsgKind: "push"},
			Event{T: tick + 1, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "push"},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push"},
			Event{T: tick + 1, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "push"},
		)
	}
	want = append(want,
		Event{T: 7, Kind: EventCrash, Node: "n1", Inc: 1},
		Event{T: 10, Kind: EventTick, Node: "n0"},
		Event{T: 10, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
		Event{T: 11, Kind: EventDrop, Node: "n0", Peer: "n1", MsgKind: "push", Err: "<err>"},
		Event{T: 11, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push", Err: "<err>"},
		Event{T: 12, Kind: EventRestart, Node: "n1", Inc: 2},
		Event{T: 12, Kind: EventTick, Node: "n1"},
		Event{T: 12, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
		Event{T: 13, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "push"},
		Event{T: 13, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "push"},
		Event{T: 15, Kind: EventTick, Node: "n0"},
		Event{T: 15, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
		Event{T: 16, Kind: EventDeliver, Node: "n1", Peer: "n0", MsgKind: "push"},
		Event{T: 16, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push"},
		Event{T: 17, Kind: EventTick, Node: "n1"},
		Event{T: 17, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
		Event{T: 18, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "push"},
		Event{T: 18, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "push"},
		Event{T: 20, Kind: EventObserve, Node: "n0"},
		Event{T: 20, Kind: EventObserve, Node: "n1"},
	)
	expectShape(t, res.Trace.Events, want)
	requireLinked(t, res.Trace.Events)
	if drop := ofKind(res.Trace.Events, EventDrop); drop[0].Err != "down" {
		t.Fatalf("the drop at a down node has Err %q, want \"down\"", drop[0].Err)
	}

	for _, c := range []struct {
		id               string
		inc              int
		pings, oks, errs int
	}{
		{"n0", 1, 4, 3, 1},
		{"n1", 1, 2, 2, 0},
		{"n1", 2, 1, 2, 0},
	} {
		n := incarnation(t, sub, c.id, c.inc)
		if n.core.pings != c.pings || n.core.oks != c.oks || n.core.errs != c.errs {
			t.Fatalf("%s incarnation %d: pings=%d oks=%d errs=%d, want %d %d %d",
				c.id, c.inc, n.core.pings, n.core.oks, n.core.errs, c.pings, c.oks, c.errs)
		}
	}
	if len(sub.nodes) != 3 {
		t.Fatalf("the subject built %d nodes, want 3: two at the start and one on the restart", len(sub.nodes))
	}
	// The node is observed as its current incarnation.
	if res.Final[1].Value != "pings:1 ops:0" {
		t.Fatalf("n1 observed %q, want the restarted incarnation's \"pings:1 ops:0\"", res.Final[1].Value)
	}
}

// A window shorter than the interval: n1 is down for [7, 8) only, so the tick
// its first life had due at 10 would find the node up again — as incarnation
// 2, ticking since 8 on its own phase. The old tick chain ends at the crash
// all the same, and the node keeps one chain.
func TestARestartReplacesTheTickChain(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 20, Settle: 10,
		Faults: []FaultEntry{{At: 7, Until: 8, Kind: FaultCrash, Node: 1}}}
	res := Run(s, &pingSubject{})
	var ticks []Dur
	for _, e := range ofKind(res.Trace.Events, EventTick) {
		if e.Node == "n1" {
			ticks = append(ticks, e.T)
		}
	}
	if want := []Dur{0, 5, 8, 13, 18, 23, 28}; !reflect.DeepEqual(ticks, want) {
		t.Fatalf("n1 ticked at %v, want %v", ticks, want)
	}
}

// n0 sends a ping at 5 and is gone before its report could reach it — by an
// answer arriving after the restart, by an early report, or by a fast-fail
// after a drop. Whichever way, incarnation 1 hears only the report of its
// first ping, the report of the second never reaches incarnation 2, and the
// ping itself is delivered whenever the network would deliver it.
func TestAReportNeverReachesALaterIncarnation(t *testing.T) {
	cases := map[string]struct {
		async     float64
		faults    []FaultEntry
		delivered bool
	}{
		"the answer comes back after the restart": {
			faults: []FaultEntry{
				{At: 5, Until: 6, Kind: FaultDelay, MinD: 4, MaxD: 4},
				{At: 7, Until: 8, Kind: FaultCrash, Node: 0},
			},
			delivered: true,
		},
		"an early report falls at the crash": {
			async:     1,
			faults:    []FaultEntry{{At: 6, Until: 8, Kind: FaultCrash, Node: 0}},
			delivered: true,
		},
		"a fast-fail falls at the crash": {
			faults: []FaultEntry{
				{At: 5, Until: 6, Kind: FaultDrop, P: 1},
				{At: 6, Until: 8, Kind: FaultCrash, Node: 0},
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 20, Settle: 10,
				AsyncDeliveryP: c.async, Faults: c.faults}
			sub := &pingSubject{}
			res := Run(s, sub)
			ev := res.Trace.Events

			lost := sendRow(t, ev, 5, "n0", "n1")
			if rs := rowsAbout(ev, EventSendResult, lost.Seq); len(rs) != 0 {
				t.Fatalf("the report of incarnation 1's ping reached a later incarnation: %+v", rs)
			}
			if got := len(rowsAbout(ev, EventDeliver, lost.Seq)) == 1; got != c.delivered {
				t.Fatalf("the ping was delivered: %v, want %v", got, c.delivered)
			}
			if n := incarnation(t, sub, "n0", 1); n.core.oks+n.core.errs != 1 {
				t.Fatalf("incarnation 1 heard %d reports, want only that of its first ping", n.core.oks+n.core.errs)
			}
			requireLinked(t, ev)
			requireDownIsSilent(t, ev)
			requireEveryEventReachesItsIncarnation(t, ev, sub, s.Nodes)
		})
	}
}

// n0's ping of t=5 is delayed to 17; n1 is down for [10, 15). The ping is
// delivered to incarnation 2 and still carries the epoch n0 last heard from
// incarnation 1 — a message of the previous life, for the core to recognise.
func TestAMessageInFlightReachesTheNewIncarnation(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 20, Settle: 10,
		Faults: []FaultEntry{
			{At: 5, Until: 6, Kind: FaultDelay, MinD: 12, MaxD: 12},
			{At: 10, Until: 15, Kind: FaultCrash, Node: 1},
		}}
	sub := &pingSubject{header: true}
	res := Run(s, sub)
	ev := res.Trace.Events

	late := rowsAbout(ev, EventDeliver, sendRow(t, ev, 5, "n0", "n1").Seq)
	if len(late) != 1 || late[0].T != 17 {
		t.Fatalf("the delayed ping was delivered as %+v, want one delivery at t=17", late)
	}
	if late[0].Epoch != 1 || late[0].PeerEpoch != 1 {
		t.Fatalf("the delivered ping carries epoch %d and peer epoch %d, want 1 and 1", late[0].Epoch, late[0].PeerEpoch)
	}
	requireDownIsSilent(t, ev)
	requireEveryEventReachesItsIncarnation(t, ev, sub, s.Nodes)
	if incarnation(t, sub, "n1", 1).core.pings != 1 {
		t.Fatal("incarnation 1 received the delayed ping")
	}
}

// n1 is down for [10, 15) and has ops at 10, 12 and 15. The crash comes first
// at 10, so the op there is refused, as is the one at 12; the restart comes
// first at 15, so that op goes to incarnation 2, and the new incarnation's
// first tick follows it at the same instant.
func TestOpsMeetTheWindowAtItsEdges(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 20, Settle: 5,
		Ops: []OpEntry{
			{At: 10, Node: 1, Op: "noop"},
			{At: 12, Node: 1, Op: "noop"},
			{At: 15, Node: 1, Op: "noop"},
		},
		Faults: []FaultEntry{{At: 10, Until: 15, Kind: FaultCrash, Node: 1}}}
	sub := &pingSubject{}
	res := Run(s, sub)
	ev := res.Trace.Events

	expectShape(t, at(ev, 10), []Event{
		{T: 10, Kind: EventCrash, Node: "n1", Inc: 1},
		{T: 10, Kind: EventOp, Node: "n1", Op: "noop", Err: "<err>"},
		{T: 10, Kind: EventTick, Node: "n0"},
		{T: 10, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
	})
	expectShape(t, at(ev, 15), []Event{
		{T: 15, Kind: EventRestart, Node: "n1", Inc: 2},
		{T: 15, Kind: EventOp, Node: "n1", Op: "noop"},
		{T: 15, Kind: EventTick, Node: "n0"},
		{T: 15, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
		{T: 15, Kind: EventTick, Node: "n1"},
		{T: 15, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
	})
	for _, e := range ofKind(ev, EventOp) {
		if e.T < 15 && e.Err != "node down" {
			t.Fatalf("the op at t=%d on the down node has Err %q, want \"node down\"", e.T, e.Err)
		}
	}
	h := res.Trace.History()
	if len(h.Ops) != 1 || h.Ops[0].T != 15 || h.Ops[0].Node != "n1" {
		t.Fatalf("History.Ops = %+v, want only the op at t=15", h.Ops)
	}
	if incarnation(t, sub, "n1", 1).ops != 0 || incarnation(t, sub, "n1", 2).ops != 1 {
		t.Fatal("the ops did not land as the window says: none on incarnation 1, one on incarnation 2")
	}
}

// A crash at 0 comes before the first tick: n1 never pings as incarnation 1,
// and the trace opens with its crash row.
func TestACrashAtZeroComesBeforeTheFirstTick(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 10, Settle: 5,
		Faults: []FaultEntry{{At: 0, Until: 5, Kind: FaultCrash, Node: 1}}}
	res := Run(s, &pingSubject{})
	ev := res.Trace.Events

	expectShape(t, at(ev, 0), []Event{
		{T: 0, Kind: EventCrash, Node: "n1", Inc: 1},
		{T: 0, Kind: EventTick, Node: "n0"},
		{T: 0, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
	})
	expectShape(t, at(ev, 1), []Event{
		{T: 1, Kind: EventDrop, Node: "n0", Peer: "n1", MsgKind: "push", Err: "<err>"},
		{T: 1, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push", Err: "<err>"},
	})
	expectShape(t, at(ev, 5), []Event{
		{T: 5, Kind: EventRestart, Node: "n1", Inc: 2},
		{T: 5, Kind: EventTick, Node: "n0"},
		{T: 5, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push"},
		{T: 5, Kind: EventTick, Node: "n1"},
		{T: 5, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "push"},
	})
	requireLinked(t, ev)
}

// n1 goes down at 7 and its window reaches past the horizon: it never comes
// back. Every later ping to it is dropped as "down", in the settle phase too,
// it is in History.Crashed, and it is observed as the incarnation that died.
func TestDeathForeverIsFinal(t *testing.T) {
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 5, Horizon: 20, Settle: 10,
		Faults: []FaultEntry{{At: 7, Until: 21, Kind: FaultCrash, Node: 1}}}
	sub := &pingSubject{}
	res := Run(s, sub)
	ev := res.Trace.Events

	h := res.Trace.History()
	if !reflect.DeepEqual(h.Crashed, []string{"n1"}) || len(h.Restarted) != 0 {
		t.Fatalf("Crashed = %v, Restarted = %v; want [n1] and none", h.Crashed, h.Restarted)
	}
	if rs := ofKind(ev, EventRestart); len(rs) != 0 || len(sub.nodes) != 2 {
		t.Fatalf("a node dead for good came back: restart rows %+v, %d nodes built", rs, len(sub.nodes))
	}
	var drops []Dur
	for _, e := range ofKind(ev, EventDrop) {
		if e.Err != "down" {
			t.Fatalf("an unexpected drop: %+v", e)
		}
		drops = append(drops, e.T)
	}
	if want := []Dur{11, 16, 21, 26}; !reflect.DeepEqual(drops, want) {
		t.Fatalf("pings to the dead node dropped at %v, want %v", drops, want)
	}
	if n := incarnation(t, sub, "n0", 1); n.core.errs != 4 {
		t.Fatalf("n0 heard %d errors, want one per ping to the dead node (4)", n.core.errs)
	}
	if res.Final[1].Value != "pings:2 ops:0" {
		t.Fatalf("n1 observed %q, want the dead incarnation's \"pings:2 ops:0\"", res.Final[1].Value)
	}
	requireDownIsSilent(t, ev)
}

func crashMixProfile() Profile {
	return Profile{
		NodesMin: 2, NodesMax: 4, MaxOps: 12, MaxFaults: 7,
		OpGen: func(*rand.Rand, int) string { return "noop" },
		FaultKinds: []FaultKind{FaultCrash, FaultCrash, FaultCrash,
			FaultDrop, FaultDelay, FaultDup, FaultPartition, FaultAckLost},
		Interval: 3, Horizon: 60, Settle: 40, NodeDeathP: 0.25,
	}
}

// The rules hold everywhere, not just in the hand tables: over generated
// scenarios that mix crash windows with every network anomaly, under every
// report timing, every row is linked to its send, nothing happens on a down
// node, and each incarnation receives exactly the events of its own life.
// The run counts the situations the rules are about, so a quiet mix fails
// instead of passing vacuously.
func TestCrashMixKeepsEveryEventWithItsIncarnation(t *testing.T) {
	var restarts, deaths, downDrops, orphanSends, lateDeliveries int
	for _, p := range []float64{0, 0.5, 1} {
		for seed := uint64(1); seed <= 150; seed++ {
			s := GenScenario(seed, crashMixProfile())
			s.AsyncDeliveryP = p
			sub := &pingSubject{sized: true, header: true}
			ev := Run(s, sub).Trace.Events

			requireMonotoneT(t, ev)
			requireLinked(t, ev)
			requireDownIsSilent(t, ev)
			requireEveryEventReachesItsIncarnation(t, ev, sub, s.Nodes)

			restarts += len(ofKind(ev, EventRestart))
			deaths += len(Trace{Events: ev}.History().Crashed)
			for _, e := range ofKind(ev, EventDrop) {
				if e.Err == "down" {
					downDrops++
				}
			}
			reported := map[uint64]bool{}
			for _, e := range ofKind(ev, EventSendResult) {
				reported[e.Sent] = true
			}
			for _, e := range ofKind(ev, EventSend) {
				if !reported[e.Seq] {
					orphanSends++
				}
			}
			for _, l := range lives(t, ev, s.Nodes) {
				for _, e := range ev[l.from:l.to] {
					if e.Kind == EventDeliver && e.Node == l.node && e.Sent < l.from {
						lateDeliveries++
					}
				}
			}
		}
	}
	for what, n := range map[string]int{
		"restarts": restarts, "deaths": deaths, "drops at a down node": downDrops,
		"sends whose report died": orphanSends, "deliveries sent before the receiver restarted": lateDeliveries,
	} {
		if n == 0 {
			t.Errorf("the mix produced no %s: the rules about them went unchecked", what)
		}
	}
}
