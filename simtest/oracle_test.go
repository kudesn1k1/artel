package simtest

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Trust tests for the oracles, run without the simulator: every
// history and every final below is built by hand, every verdict is computed
// by hand. Convergence and CounterSum judge the outcome; EventualDelivery
// judges the dissemination pattern the subject claims — Direct: the origin
// pushes to every peer itself; Relay: a causal chain of pushes suffices —
// and owes an update to every live node once it reached one. A send carries
// an update only if it was emitted after the sender learned it (row order,
// never virtual time); a pull, an ack and a refused push carry nothing.
// Quiescence and NoRefusals judge how the protocol behaved rather than where
// it ended: who still pushes at the end of the run, and whether a receiver
// refused a message. Crashed lists the nodes dead at the END of the run:
// what they did while alive stands.

func obs(node, v string) Observation {
	return Observation{Node: node, State: []byte(v), Value: v}
}

// finals builds observations for nodes "n0".."n{k-1}", index-aligned with the
// rosters the tests use.
func finals(vs ...string) []Observation {
	out := make([]Observation, len(vs))
	for i, v := range vs {
		out[i] = obs(nodeID(i), v)
	}
	return out
}

func push(sent, seq uint64, from, to string) Delivery {
	return Delivery{Seq: seq, Sent: sent, From: from, To: to, Kind: "push"}
}

// requireViolations asserts the count and that every listed word is on some
// Detail (the wording is the implementation's; the facts are not).
func requireViolations(t *testing.T, got []Violation, wantN int, mentions ...string) {
	t.Helper()
	if len(got) != wantN {
		t.Fatalf("%d violations, want %d: %+v", len(got), wantN, got)
	}
	for _, word := range mentions {
		found := false
		for _, v := range got {
			if strings.Contains(v.Detail, word) {
				found = true
			}
		}
		if !found {
			t.Fatalf("no violation mentions %q: %+v", word, got)
		}
	}
}

func TestConvergence(t *testing.T) {
	three := History{Nodes: []string{"n0", "n1", "n2"}}
	o := Convergence()

	requireViolations(t, o.Check(three, finals("5", "5", "5")), 0)
	requireViolations(t, o.Check(three, finals("5", "4", "5")), 1, "n1", "4")

	t.Run("state decides, not value", func(t *testing.T) {
		// Two counters worth 5 with the contributions swapped: equal values,
		// different states — not converged.
		final := []Observation{
			{Node: "n0", State: []byte(`{"n0":3,"n1":2}`), Value: "5"},
			{Node: "n1", State: []byte(`{"n0":2,"n1":3}`), Value: "5"},
		}
		requireViolations(t, o.Check(History{Nodes: []string{"n0", "n1"}}, final), 1)
	})

	t.Run("a dead node is not compared", func(t *testing.T) {
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n1"}}
		requireViolations(t, o.Check(h, finals("5", "garbage", "5")), 0)
	})

	t.Run("silent alone and on nothing", func(t *testing.T) {
		requireViolations(t, o.Check(History{Nodes: []string{"n0"}}, finals("5")), 0)
		requireViolations(t, o.Check(History{}, nil), 0)
	})
}

func TestCounterSum(t *testing.T) {
	two := []string{"n0", "n1"}
	ops := []Op{{Seq: 1, Node: "n0", Op: "inc:2"}, {Seq: 2, Node: "n1", Op: "inc:3"}}
	o := CounterSum()

	requireViolations(t, o.Check(History{Nodes: two, Ops: ops}, finals("5", "5")), 0)
	requireViolations(t, o.Check(History{Nodes: two, Ops: ops}, finals("5", "4")), 1, "n1", "4", "5")

	t.Run("dec is the family's other op", func(t *testing.T) {
		ops := []Op{{Seq: 1, Node: "n0", Op: "inc:5"}, {Seq: 2, Node: "n1", Op: "dec:2"}}
		requireViolations(t, o.Check(History{Nodes: two, Ops: ops}, finals("3", "3")), 0)
		requireViolations(t, o.Check(History{Nodes: two, Ops: ops}, finals("3", "5")), 1, "n1")
	})

	t.Run("no ops means zero", func(t *testing.T) {
		requireViolations(t, o.Check(History{Nodes: two}, finals("0", "0")), 0)
		requireViolations(t, o.Check(History{Nodes: two}, finals("0", "1")), 1, "n1")
	})

	t.Run("a dead node is not read", func(t *testing.T) {
		h := History{Nodes: two, Ops: ops, Crashed: []string{"n1"}}
		requireViolations(t, o.Check(h, finals("5", "")), 0)
	})

	t.Run("cannot vouch for what it cannot read", func(t *testing.T) {
		// A wrong attachment is reported, not hidden: an op outside the counter
		// vocabulary, or a value that is not a number.
		h := History{Nodes: two, Ops: []Op{{Seq: 1, Node: "n0", Op: "add:x"}}}
		requireViolations(t, o.Check(h, finals("0", "0")), 1, "add:x")
		requireViolations(t, o.Check(History{Nodes: two, Ops: ops}, finals("5", "five")), 1, "n1", "five")
	})

	requireViolations(t, o.Check(History{}, nil), 0)
}

// A dead node's ops are owed to nobody, yet they cannot reach the survivors
// in any shape: each replica of the node — one per incarnation, since a
// restarted node starts afresh under a new replica id — reaches a node as a
// prefix of its ops, because a receiver merges a run only if it starts no
// later than what it holds and relay forwards in the same order. So every
// live value is L, the live origins' exact sum, plus some prefix sum of each
// dead replica. Here the live origins are n0 (inc:4) and n1 (inc:6): L = 10.
func TestCounterSumDeadOrigins(t *testing.T) {
	o := CounterSum()
	live := []Op{{Seq: 1, Node: "n0", Op: "inc:4", Inc: 1}, {Seq: 2, Node: "n1", Op: "inc:6", Inc: 1}}
	// judge reads every live node at v, the dead ones at "" (never read).
	judge := func(h History, v string) []Violation {
		final := make([]Observation, len(h.Nodes))
		for i, n := range h.Nodes {
			final[i] = obs(n, v)
			if slices.Contains(h.Crashed, n) {
				final[i] = obs(n, "")
			}
		}
		return o.Check(h, final)
	}
	check := func(t *testing.T, h History, legal, illegal []string) {
		t.Helper()
		lives := len(h.Nodes) - len(h.Crashed)
		for _, v := range legal {
			requireViolations(t, judge(h, v), 0)
		}
		for _, v := range illegal {
			requireViolations(t, judge(h, v), lives, "n0", "n1", v)
		}
	}

	t.Run("one dead replica: its prefixes and nothing else", func(t *testing.T) {
		// n2 did inc:3, then dec:1, then died: 10 (nothing reached), 13 (the
		// inc), 12 (both). 9 is the dec without the inc before it, 11 no
		// subset of n2's ops can give, 14 and 8 lie beyond any.
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"},
			Ops: append(slices.Clone(live), Op{Seq: 3, Node: "n2", Op: "inc:3", Inc: 1}, Op{Seq: 4, Node: "n2", Op: "dec:1", Inc: 1})}
		check(t, h, []string{"10", "13", "12"}, []string{"9", "11", "14", "8"})
	})

	t.Run("prefixes follow trace order, not values", func(t *testing.T) {
		// dec:1 first this time: 10, 9, 12 — and 13, the inc without the dec
		// before it, is out.
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"},
			Ops: append(slices.Clone(live), Op{Seq: 3, Node: "n2", Op: "dec:1", Inc: 1}, Op{Seq: 4, Node: "n2", Op: "inc:3", Inc: 1})}
		check(t, h, []string{"10", "9", "12"}, []string{"13", "11"})
	})

	t.Run("two dead nodes: one prefix of each", func(t *testing.T) {
		// n2: inc:3, dec:1 → +0, +3, +2; n3: inc:5 → +0, +5. Their sums: 0, 2,
		// 3, 5, 7, 8.
		h := History{Nodes: []string{"n0", "n1", "n2", "n3"}, Crashed: []string{"n2", "n3"},
			Ops: append(slices.Clone(live),
				Op{Seq: 3, Node: "n2", Op: "inc:3", Inc: 1}, Op{Seq: 4, Node: "n3", Op: "inc:5", Inc: 1},
				Op{Seq: 5, Node: "n2", Op: "dec:1", Inc: 1})}
		check(t, h, []string{"10", "12", "13", "15", "17", "18"}, []string{"11", "14", "16", "19", "9"})
	})

	t.Run("each incarnation is its own replica", func(t *testing.T) {
		// n2's first incarnation did inc:3 and crashed before shipping it;
		// the second did inc:5, shipped it and died for good. 15 — the second
		// without the first — is legal: judged per node it would be a gap.
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"}, Restarted: []string{"n2"},
			Ops: append(slices.Clone(live), Op{Seq: 3, Node: "n2", Op: "inc:3", Inc: 1}, Op{Seq: 6, Node: "n2", Op: "inc:5", Inc: 2})}
		check(t, h, []string{"10", "13", "15", "18"}, []string{"11", "14", "19"})
	})

	t.Run("a hand-built history without incarnations is one replica per node", func(t *testing.T) {
		// The same two ops with Inc left zero: one replica, so 15 is the
		// second op without the first.
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"},
			Ops: []Op{{Seq: 1, Node: "n0", Op: "inc:4"}, {Seq: 2, Node: "n1", Op: "inc:6"},
				{Seq: 3, Node: "n2", Op: "inc:3"}, {Seq: 6, Node: "n2", Op: "inc:5"}}}
		check(t, h, []string{"10", "13", "18"}, []string{"15"})
	})

	t.Run("a restarted node alive at the end is a live origin", func(t *testing.T) {
		// Oracles judge by node at the end: n1 came back, so every op of every
		// incarnation of it is owed — 10 exactly.
		h := History{Nodes: []string{"n0", "n1"}, Restarted: []string{"n1"},
			Ops: []Op{{Seq: 1, Node: "n0", Op: "inc:4", Inc: 1}, {Seq: 2, Node: "n1", Op: "inc:2", Inc: 1}, {Seq: 5, Node: "n1", Op: "inc:4", Inc: 2}}}
		check(t, h, []string{"10"}, []string{"8", "6", "4"})
	})

	t.Run("one live node off the set", func(t *testing.T) {
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"},
			Ops: append(slices.Clone(live), Op{Seq: 3, Node: "n2", Op: "inc:3", Inc: 1})}
		requireViolations(t, o.Check(h, []Observation{obs("n0", "13"), obs("n1", "11"), obs("n2", "")}), 1, "n1", "11")
	})

	t.Run("cannot vouch for a dead node's op it cannot read", func(t *testing.T) {
		h := History{Nodes: []string{"n0", "n1", "n2"}, Crashed: []string{"n2"},
			Ops: append(slices.Clone(live), Op{Seq: 3, Node: "n2", Op: "add:x", Inc: 1})}
		requireViolations(t, judge(h, "10"), 1, "add:x")
	})

	t.Run("nobody alive, nothing to judge", func(t *testing.T) {
		h := History{Nodes: []string{"n0", "n1"}, Crashed: []string{"n0", "n1"}, Ops: live}
		requireViolations(t, judge(h, ""), 0)
	})
}

// The delivery table: one op by n0 (row 1 unless stated), three nodes unless
// stated. want lists the nodes a verdict must name as missing, per pattern;
// nil = silent.
type deliveryCase struct {
	name string
	h    History
	want map[Pattern][]string
}

func both(direct, relay []string) map[Pattern][]string {
	return map[Pattern][]string{Direct: direct, Relay: relay}
}

func TestEventualDelivery(t *testing.T) {
	n3 := []string{"n0", "n1", "n2"}
	op := []Op{{Seq: 1, Node: "n0", Op: "inc:1"}}
	silent := both(nil, nil)
	missing := func(ids ...string) map[Pattern][]string { return both(ids, ids) }

	cases := []deliveryCase{
		{
			name: "the origin pushes to everyone",
			h:    History{Nodes: n3, Ops: op, Deliveries: []Delivery{push(2, 3, "n0", "n1"), push(4, 5, "n0", "n2")}},
			want: silent,
		},
		{
			name: "a node that receives nothing is missing, even if it never appears in a row",
			h:    History{Nodes: n3, Ops: op, Deliveries: []Delivery{push(2, 3, "n0", "n1")}},
			want: missing("n2"),
		},
		{
			name: "a push sent before the op carries nothing, even when delivered after it",
			// rows: 2 = n0 sends to n2, 5 = the op, 7 = the delayed push lands on n2
			h: History{Nodes: n3, Ops: []Op{{Seq: 5, Node: "n0", Op: "inc:1"}},
				Deliveries: []Delivery{push(2, 7, "n0", "n2"), push(6, 8, "n0", "n1")}},
			want: missing("n2"),
		},
		{
			name: "a pull carries nothing",
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"),
				{Seq: 5, Sent: 4, From: "n0", To: "n2", Kind: "pull"},
			}},
			want: missing("n2"),
		},
		{
			name: "an ack carries nothing",
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"),
				{Seq: 5, Sent: 4, From: "n0", To: "n2", Kind: "ack"},
			}},
			want: missing("n2"),
		},
		{
			name: "a refused push carries nothing",
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"),
				{Seq: 5, Sent: 4, From: "n0", To: "n2", Kind: "push", Err: "gap"},
			}},
			want: missing("n2"),
		},
		{
			name: "relay: a refused push teaches its receiver nothing to forward",
			// rows: 2 = n0 sends, 3 = n1 refuses it, 4 = n1 sends, 5 = n2 receives
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				{Seq: 3, Sent: 2, From: "n0", To: "n1", Kind: "push", Err: "gap"},
				push(4, 5, "n1", "n2"),
			}},
			want: missing("n1", "n2"),
		},
		{
			name: "relay: a refused forward carries nothing",
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"),
				{Seq: 5, Sent: 4, From: "n1", To: "n2", Kind: "push", Err: "gap"},
			}},
			want: missing("n2"),
		},
		{
			name: "relay: a peer forwards after it learned",
			h:    History{Nodes: n3, Ops: op, Deliveries: []Delivery{push(2, 3, "n0", "n1"), push(4, 5, "n1", "n2")}},
			want: both([]string{"n2"}, nil),
		},
		{
			name: "relay: a forward sent before the peer learned carries nothing",
			// rows: 2 = n0 sends, 3 = n1 sends, 4 = n1 receives, 5 = n2 receives
			h: History{Nodes: n3, Ops: op, Deliveries: []Delivery{
				{Seq: 4, Sent: 2, From: "n0", To: "n1", Kind: "push"},
				{Seq: 5, Sent: 3, From: "n1", To: "n2", Kind: "push"},
			}},
			want: missing("n2"),
		},
		{
			name: "relay: two hops",
			h: History{Nodes: []string{"n0", "n1", "n2", "n3"}, Ops: op, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"), push(4, 5, "n1", "n2"), push(6, 7, "n2", "n3"),
			}},
			want: both([]string{"n2", "n3"}, nil),
		},
		{
			name: "traffic from a node that has not learned is not delivery",
			h:    History{Nodes: n3, Ops: op, Deliveries: []Delivery{push(2, 3, "n1", "n2"), push(4, 5, "n1", "n0")}},
			want: missing("n1", "n2"),
		},
		{
			name: "dead origin that reached one survivor owes the rest",
			h:    History{Nodes: n3, Ops: op, Crashed: []string{"n0"}, Deliveries: []Delivery{push(2, 3, "n0", "n1")}},
			want: missing("n2"),
		},
		{
			name: "dead origin, the survivor relays: only the relay pattern delivers",
			h: History{Nodes: n3, Ops: op, Crashed: []string{"n0"}, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"), push(4, 5, "n1", "n2"),
			}},
			want: both([]string{"n2"}, nil),
		},
		{
			name: "dead origin that reached no survivor owes nothing",
			h:    History{Nodes: n3, Ops: op, Crashed: []string{"n0"}},
			want: silent,
		},
		{
			name: "dead origin that reached only a node that died too owes nothing",
			h: History{Nodes: n3, Ops: op, Crashed: []string{"n0", "n1"}, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"),
			}},
			want: silent,
		},
		{
			name: "dead origin whose push was refused reached no survivor",
			h: History{Nodes: n3, Ops: op, Crashed: []string{"n0"}, Deliveries: []Delivery{
				{Seq: 3, Sent: 2, From: "n0", To: "n1", Kind: "push", Err: "gap"},
			}},
			want: silent,
		},
		{
			name: "a dead receiver is not owed",
			h:    History{Nodes: n3, Ops: op, Crashed: []string{"n2"}, Deliveries: []Delivery{push(2, 3, "n0", "n1")}},
			want: silent,
		},
		{
			name: "a relay that died at the end still relayed while alive",
			h: History{Nodes: n3, Ops: op, Crashed: []string{"n1"}, Deliveries: []Delivery{
				push(2, 3, "n0", "n1"), push(4, 5, "n1", "n2"),
			}},
			want: both([]string{"n2"}, nil),
		},
		{
			name: "alone",
			h:    History{Nodes: []string{"n0"}, Ops: op},
			want: silent,
		},
		{
			name: "nothing",
			h:    History{},
			want: silent,
		},
	}

	for _, c := range cases {
		for pattern, miss := range c.want {
			o := EventualDelivery(pattern)
			t.Run(c.name+"/"+o.Name(), func(t *testing.T) {
				final := make([]Observation, len(c.h.Nodes))
				got := o.Check(c.h, final)
				if miss == nil {
					requireViolations(t, got, 0)
					return
				}
				// One verdict per op, naming the origin, the op and every
				// missing node.
				requireViolations(t, got, 1, append([]string{"n0", "inc:1"}, miss...)...)
			})
		}
	}
}

func TestEventualDeliveryJudgesEachOp(t *testing.T) {
	// n0's op reaches everyone; n1's op (row 6) reaches n0 only — and n0's
	// push to n2 (row 4) predates n0 learning it (row 8), so even a relay
	// has no chain to n2.
	h := History{
		Nodes: []string{"n0", "n1", "n2"},
		Ops:   []Op{{Seq: 1, Node: "n0", Op: "inc:1"}, {Seq: 6, Node: "n1", Op: "inc:2"}},
		Deliveries: []Delivery{
			push(2, 3, "n0", "n1"), push(4, 5, "n0", "n2"),
			push(7, 8, "n1", "n0"),
		},
	}
	for _, pattern := range []Pattern{Direct, Relay} {
		got := EventualDelivery(pattern).Check(h, make([]Observation, 3))
		requireViolations(t, got, 1, "n1", "inc:2", "n2")
	}
}

func TestOracleNames(t *testing.T) {
	for _, c := range []struct {
		o    Oracle
		want string
	}{
		{EventualDelivery(Direct), "delivery/direct"},
		{EventualDelivery(Relay), "delivery/relay"},
		{Quiescence(10), "quiescence"},
		{NoRefusals(), "no_refusals"},
	} {
		if got := c.o.Name(); got != c.want {
			t.Fatalf("Name() = %q, want %q", got, c.want)
		}
	}
}

// Quiescence: once a run has converged, nobody keeps pushing to a live peer.
// It looks at the half-open window [End − window, End) and counts pushes
// only — an ack or a pull carries no state, and a resync that never ends
// shows up as pushes anyway, since the answer to a pull is one. A push to a
// node dead at the end is a retry its sender cannot know to stop. One
// violation per sender → receiver pair, with the number of pushes.
func TestQuiescence(t *testing.T) {
	nodes := []string{"n0", "n1", "n2"}
	fin := finals("0", "0", "0")
	at := func(when Dur, from, to string) Send { return Send{T: when, From: from, To: to, Kind: "push"} }
	run := func(sends ...Send) History { return History{Nodes: nodes, Sends: sends, End: 100} }
	o := Quiescence(10)

	t.Run("silent", func(t *testing.T) {
		requireViolations(t, o.Check(run(), fin), 0)
		requireViolations(t, o.Check(run(at(10, "n0", "n1"), at(89, "n1", "n2")), fin), 0)
	})

	t.Run("the window starts at End − window and stops short of End", func(t *testing.T) {
		requireViolations(t, o.Check(run(at(90, "n0", "n1")), fin), 1, "n0", "n1")
		requireViolations(t, o.Check(run(at(99, "n0", "n1")), fin), 1, "n0", "n1")
		requireViolations(t, o.Check(run(at(100, "n0", "n1")), fin), 0)
	})

	t.Run("acks and pulls do not count", func(t *testing.T) {
		h := run(Send{T: 95, From: "n0", To: "n1", Kind: "ack"}, Send{T: 96, From: "n1", To: "n2", Kind: "pull"})
		requireViolations(t, o.Check(h, fin), 0)
	})

	t.Run("pushes to a node dead at the end do not count", func(t *testing.T) {
		h := run(at(95, "n0", "n2"), at(97, "n1", "n2"))
		h.Crashed = []string{"n2"}
		requireViolations(t, o.Check(h, fin), 0)
	})

	t.Run("a node that came back is a live peer", func(t *testing.T) {
		h := run(at(95, "n0", "n2"))
		h.Restarted = []string{"n2"}
		requireViolations(t, o.Check(h, fin), 1, "n0", "n2")
	})

	t.Run("one violation per pair, counting its pushes", func(t *testing.T) {
		requireViolations(t, o.Check(run(at(91, "n0", "n1"), at(95, "n0", "n1"), at(99, "n0", "n1")), fin), 1, "n0", "n1", "3")
	})

	t.Run("a pair has a direction", func(t *testing.T) {
		requireViolations(t, o.Check(run(at(91, "n0", "n1"), at(92, "n1", "n0")), fin), 2)
		requireViolations(t, o.Check(run(at(91, "n0", "n1"), at(92, "n0", "n2"), at(93, "n2", "n1"), at(94, "n0", "n1")), fin), 3)
	})

	t.Run("the verdict does not depend on map order", func(t *testing.T) {
		h := run(at(91, "n0", "n1"), at(92, "n1", "n0"), at(93, "n0", "n2"), at(94, "n2", "n0"), at(95, "n1", "n2"), at(96, "n2", "n1"))
		first := o.Check(h, fin)
		for range 20 {
			if again := o.Check(h, fin); !reflect.DeepEqual(again, first) {
				t.Fatalf("two checks of one history disagree:\n%+v\n%+v", first, again)
			}
		}
	})

	t.Run("a window that is not positive is reported, not trusted", func(t *testing.T) {
		// An empty window would stay silent on any run; silence must mean
		// "checked and clean".
		requireViolations(t, Quiescence(0).Check(run(), fin), 1, "window")
		requireViolations(t, Quiescence(-5).Check(run(at(95, "n0", "n1")), fin), 1, "window")
	})
}

// NoRefusals: a receiver refuses a message — a gap, an undecodable payload,
// an unknown sender — only on a bug, unless the run has restarts: then a
// refusal can be the first step of a legal repair, the trace cannot tell
// the two apart, and the oracle says it is not applicable rather than stay
// silent. A message that reaches a node that is down is a drop row, not a
// delivery, so a death alone leaves the oracle applicable.
func TestNoRefusals(t *testing.T) {
	nodes := []string{"n0", "n1", "n2"}
	fin := finals("0", "0", "0")
	o := NoRefusals()
	refusals := []Delivery{
		{Seq: 3, Sent: 2, From: "n0", To: "n1", Kind: "push", Err: "gap at 3"},
		{Seq: 5, Sent: 4, From: "n2", To: "n0", Kind: "pull", Err: "unknown peer n2"},
		{Seq: 7, Sent: 6, From: "n1", To: "n2", Kind: "ack", Err: "undecodable"},
	}

	t.Run("silent without refusals", func(t *testing.T) {
		h := History{Nodes: nodes, Deliveries: []Delivery{push(2, 3, "n0", "n1"), push(4, 5, "n1", "n2")}}
		requireViolations(t, o.Check(h, fin), 0)
		requireViolations(t, o.Check(History{}, nil), 0)
	})

	t.Run("one violation per refusal, of any kind", func(t *testing.T) {
		h := History{Nodes: nodes, Deliveries: append([]Delivery{push(1, 2, "n1", "n0")}, refusals...)}
		requireViolations(t, o.Check(h, fin), 3, "gap at 3", "unknown peer n2", "undecodable")
		requireViolations(t, o.Check(History{Nodes: nodes, Deliveries: refusals[:1]}, fin), 1, "n0", "n1", "gap at 3")
	})

	t.Run("a death without a restart leaves it applicable", func(t *testing.T) {
		h := History{Nodes: nodes, Crashed: []string{"n2"}, Deliveries: refusals[:1]}
		requireViolations(t, o.Check(h, fin), 1, "gap at 3")
	})

	t.Run("a run with restarts is not its to judge", func(t *testing.T) {
		h := History{Nodes: nodes, Restarted: []string{"n1"}, Deliveries: refusals}
		requireViolations(t, o.Check(h, fin), 1, "not applicable")
		h.Deliveries = nil
		requireViolations(t, o.Check(h, fin), 1, "not applicable")
	})
}

// History is the trace distilled for oracles: the node set from the observe
// rows, accepted ops (an op row with Err was refused by the subject) with the
// incarnation that applied each, every send, every deliver with its send link
// and the receiver's refusal, the nodes down at the end (their last lifecycle
// row is a crash) and those that ever restarted, and the observation instant
// — and nothing else: the scheduler's vocabulary stays in the trace.
func TestTraceHistory(t *testing.T) {
	tr := Trace{Events: []Event{
		{T: 0, Seq: 0, Kind: EventTick, Node: "n0"},
		{T: 0, Seq: 1, Kind: EventSend, Node: "n0", Peer: "n1", MsgKind: "push", Size: 3, Epoch: 1, Hi: 1},
		{T: 1, Seq: 2, Kind: EventDeliver, Node: "n1", Peer: "n0", MsgKind: "push", Size: 3, Epoch: 1, Hi: 1, Sent: 1},
		{T: 1, Seq: 3, Kind: EventSendResult, Node: "n0", Peer: "n1", MsgKind: "push", Epoch: 1, Hi: 1, Sent: 1},
		{T: 2, Seq: 4, Kind: EventOp, Node: "n1", Op: "inc:2"},
		{T: 2, Seq: 5, Kind: EventOp, Node: "n0", Op: "inc:9", Err: "refused"},
		{T: 3, Seq: 6, Kind: EventSend, Node: "n1", Peer: "n0", MsgKind: "pull"},
		{T: 3, Seq: 7, Kind: EventDup, Node: "n1", Peer: "n0", MsgKind: "pull", Sent: 6},
		{T: 4, Seq: 8, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "pull", Sent: 6},
		{T: 4, Seq: 9, Kind: EventDeliver, Node: "n0", Peer: "n1", MsgKind: "pull", Sent: 6, Err: "refused"},
		{T: 4, Seq: 10, Kind: EventSendResult, Node: "n1", Peer: "n0", MsgKind: "pull", Sent: 6, Err: "failed to ack: lost"},
		{T: 5, Seq: 11, Kind: EventSend, Node: "n0", Peer: "n2", MsgKind: "ack", Epoch: 1, PeerEpoch: 2, Hi: 4},
		{T: 6, Seq: 12, Kind: EventCrash, Node: "n1", Inc: 1},
		{T: 6, Seq: 13, Kind: EventCrash, Node: "n2", Inc: 1},
		{T: 7, Seq: 14, Kind: EventRestart, Node: "n2", Inc: 2},
		{T: 7, Seq: 15, Kind: EventRestart, Node: "n1", Inc: 2},
		{T: 8, Seq: 16, Kind: EventCrash, Node: "n2", Inc: 2},
		{T: 8, Seq: 17, Kind: EventOp, Node: "n1", Op: "inc:1"},
		{T: 9, Seq: 18, Kind: EventObserve, Node: "n0"},
		{T: 9, Seq: 19, Kind: EventObserve, Node: "n1"},
		{T: 9, Seq: 20, Kind: EventObserve, Node: "n2"},
	}}
	h := tr.History()

	if want := []string{"n0", "n1", "n2"}; !reflect.DeepEqual(h.Nodes, want) {
		t.Fatalf("Nodes = %v, want %v", h.Nodes, want)
	}
	// n1's second op comes after its restart: its second incarnation made it.
	if want := []Op{{T: 2, Seq: 4, Node: "n1", Op: "inc:2", Inc: 1}, {T: 8, Seq: 17, Node: "n1", Op: "inc:1", Inc: 2}}; !reflect.DeepEqual(h.Ops, want) {
		t.Fatalf("Ops = %+v, want %+v (the refused op must be dropped)", h.Ops, want)
	}
	wantS := []Send{
		{T: 0, Seq: 1, From: "n0", To: "n1", Kind: "push"},
		{T: 3, Seq: 6, From: "n1", To: "n0", Kind: "pull"},
		{T: 5, Seq: 11, From: "n0", To: "n2", Kind: "ack"},
	}
	if !reflect.DeepEqual(h.Sends, wantS) {
		t.Fatalf("Sends = %+v, want %+v", h.Sends, wantS)
	}
	wantD := []Delivery{
		{T: 1, Seq: 2, Sent: 1, From: "n0", To: "n1", Kind: "push"},
		{T: 4, Seq: 8, Sent: 6, From: "n1", To: "n0", Kind: "pull"},
		{T: 4, Seq: 9, Sent: 6, From: "n1", To: "n0", Kind: "pull", Err: "refused"},
	}
	if !reflect.DeepEqual(h.Deliveries, wantD) {
		t.Fatalf("Deliveries = %+v, want %+v", h.Deliveries, wantD)
	}
	// n1 came back after its crash; n2 came back and died again.
	if want := []string{"n2"}; !reflect.DeepEqual(h.Crashed, want) {
		t.Fatalf("Crashed = %v, want %v", h.Crashed, want)
	}
	if want := []string{"n1", "n2"}; !reflect.DeepEqual(h.Restarted, want) {
		t.Fatalf("Restarted = %v, want %v (sorted)", h.Restarted, want)
	}
	if h.End != 9 {
		t.Fatalf("End = %d, want 9 (the observe rows)", h.End)
	}

	empty := Trace{}.History()
	if len(empty.Nodes)+len(empty.Ops)+len(empty.Sends)+len(empty.Deliveries)+len(empty.Crashed)+len(empty.Restarted) != 0 || empty.End != 0 {
		t.Fatalf("an empty trace distils to %+v, want an empty history", empty)
	}
}

// stubOracle records what Run hands it and always reports one violation,
// naming itself as every oracle does: attribution has to survive a direct
// Check call, since a hand-built History never passes through Run.
type stubOracle struct {
	h     History
	final []Observation
}

func (s *stubOracle) Name() string { return "stub" }

func (s *stubOracle) Check(h History, final []Observation) []Violation {
	s.h, s.final = h, final
	return []Violation{{Oracle: s.Name(), Detail: "always"}}
}

func TestRunAttachesOracles(t *testing.T) {
	// Ticks at 0 and 10, deliveries at 1 and 11: both nodes count 2 pings, but
	// n1 alone applies an op — the ping states diverge, and Convergence sees
	// it without knowing what a ping is.
	s := Scenario{Seed: 1, Nodes: 2, Topology: FullMesh(2), Interval: 10, Horizon: 12,
		Ops: []OpEntry{{At: 5, Node: 1, Op: "noop"}}}
	stub := &stubOracle{}
	res := Run(s, &pingSubject{}, stub, Convergence())

	if want := []string{"n0", "n1"}; !reflect.DeepEqual(stub.h.Nodes, want) {
		t.Fatalf("the oracle saw Nodes %v, want %v", stub.h.Nodes, want)
	}
	if len(stub.h.Ops) != 1 || stub.h.Ops[0].Node != "n1" || stub.h.Ops[0].Op != "noop" || stub.h.Ops[0].T != 5 {
		t.Fatalf("the oracle saw Ops %+v, want n1's noop at t=5 in id space", stub.h.Ops)
	}
	if got, want := len(stub.h.Deliveries), len(ofKind(res.Trace.Events, EventDeliver)); got != want {
		t.Fatalf("the oracle saw %d deliveries, the trace has %d", got, want)
	}
	if !reflect.DeepEqual(stub.final, res.Final) {
		t.Fatalf("the oracle saw finals %+v, Run returned %+v", stub.final, res.Final)
	}

	if len(res.Violations) != 2 {
		t.Fatalf("Violations = %+v, want the stub's and Convergence's, in attachment order", res.Violations)
	}
	if v := res.Violations[0]; v.Oracle != "stub" || v.Detail != "always" {
		t.Fatalf("Violations[0] = %+v, want the stub's, carrying its name", v)
	}
	if v := res.Violations[1]; v.Oracle != Convergence().Name() || !strings.Contains(v.Detail, "n1") {
		t.Fatalf("Violations[1] = %+v, want Convergence naming n1", v)
	}
}
