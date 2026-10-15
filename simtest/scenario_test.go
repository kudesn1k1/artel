package simtest

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Contract tests for GenScenario: a scenario is a pure function of its seed,
// and everything it draws stays inside the profile's bounds. Hand-written
// scenarios are validated by Run, not here.

func testProfile() Profile {
	return Profile{
		NodesMin:  2,
		NodesMax:  5,
		MaxOps:    20,
		MaxFaults: 6,
		OpGen: func(r *rand.Rand, node int) string {
			return fmt.Sprintf("inc:%d", r.IntN(10)+1)
		},
		FaultKinds: []FaultKind{FaultDrop, FaultDelay, FaultDup, FaultPartition, FaultAckLost},
		Interval:   10,
		Horizon:    200,
		Settle:     100,
	}
}

// What GenScenario draws is pinned for three seeds of the test profile. Many
// tests and recorded numbers rely on «seed N is this scenario», so a change
// to the draws must land here as a deliberate edit of these literals, never
// silently. Compared field by field, not by the scenario digest: a new field
// changes the JSON, and so the digest, of every scenario.
func TestGenScenarioDrawsArePinned(t *testing.T) {
	want := map[uint64]Scenario{
		1: {
			Nodes:    5,
			Topology: FullMesh(5),
			Ops: []OpEntry{
				{At: 4, Node: 3, Op: "inc:8"},
			},
			Faults: []FaultEntry{
				{At: 118, Until: 144, Kind: FaultAckLost, P: 0.2919787513446752},
				{At: 14, Until: 195, Kind: FaultDup, P: 0.11066363989071115},
				{At: 48, Until: 169, Kind: FaultAckLost, P: 0.3613717518861488},
			},
		},
		2: {
			Nodes:    5,
			Topology: FullMesh(5),
			Ops: []OpEntry{
				{At: 54, Node: 1, Op: "inc:2"},
				{At: 17, Node: 3, Op: "inc:7"},
				{At: 67, Node: 4, Op: "inc:8"},
				{At: 151, Node: 0, Op: "inc:3"},
				{At: 151, Node: 3, Op: "inc:10"},
				{At: 6, Node: 4, Op: "inc:6"},
				{At: 48, Node: 2, Op: "inc:8"},
				{At: 113, Node: 0, Op: "inc:4"},
				{At: 96, Node: 4, Op: "inc:8"},
				{At: 166, Node: 3, Op: "inc:3"},
				{At: 85, Node: 4, Op: "inc:3"},
				{At: 127, Node: 4, Op: "inc:5"},
				{At: 117, Node: 4, Op: "inc:9"},
				{At: 189, Node: 1, Op: "inc:3"},
				{At: 102, Node: 3, Op: "inc:9"},
				{At: 21, Node: 3, Op: "inc:4"},
				{At: 25, Node: 4, Op: "inc:3"},
			},
			Faults: []FaultEntry{
				{At: 182, Until: 188, Kind: FaultPartition, Group: []int{3}},
				{At: 67, Until: 132, Kind: FaultDelay, MinD: 82, MaxD: 122},
			},
		},
		3: {
			Nodes:    5,
			Topology: FullMesh(5),
			Ops: []OpEntry{
				{At: 142, Node: 0, Op: "inc:6"},
				{At: 175, Node: 3, Op: "inc:7"},
				{At: 163, Node: 4, Op: "inc:8"},
				{At: 22, Node: 2, Op: "inc:7"},
				{At: 42, Node: 4, Op: "inc:10"},
				{At: 110, Node: 0, Op: "inc:9"},
				{At: 54, Node: 4, Op: "inc:5"},
				{At: 126, Node: 3, Op: "inc:3"},
				{At: 43, Node: 4, Op: "inc:2"},
				{At: 181, Node: 1, Op: "inc:7"},
				{At: 12, Node: 1, Op: "inc:9"},
				{At: 18, Node: 1, Op: "inc:9"},
				{At: 89, Node: 1, Op: "inc:10"},
				{At: 151, Node: 1, Op: "inc:10"},
				{At: 76, Node: 3, Op: "inc:10"},
				{At: 54, Node: 2, Op: "inc:3"},
				{At: 52, Node: 3, Op: "inc:2"},
				{At: 128, Node: 4, Op: "inc:2"},
				{At: 195, Node: 2, Op: "inc:2"},
			},
			Faults: []FaultEntry{
				{At: 125, Until: 146, Kind: FaultDelay, MinD: 192, MaxD: 193},
				{At: 133, Until: 162, Kind: FaultAckLost, P: 0.174839280721222},
				{At: 123, Until: 136, Kind: FaultPartition, Group: []int{3, 0}},
			},
		},
	}
	for seed, w := range want {
		s := GenScenario(seed, testProfile())
		if s.Nodes != w.Nodes || !reflect.DeepEqual(s.Topology, w.Topology) ||
			!reflect.DeepEqual(s.Ops, w.Ops) || !reflect.DeepEqual(s.Faults, w.Faults) {
			t.Fatalf("seed %d draws\n %+v\nwant\n %+v", seed, s, w)
		}
	}
}

// The pinned seeds above show what the draws look like; this guards them
// wholesale. Three hundred seeds of the test profile and of a sparse one,
// where most scenarios have no ops or no faults, are pinned by a fingerprint
// of everything drawn. Only drawn fields enter it, so a new scenario field
// does not move it; a deliberate change to the draws updates it here.
func TestGenScenarioWithoutCrashesKeepsItsDraws(t *testing.T) {
	sparse := testProfile()
	sparse.NodesMax, sparse.MaxOps, sparse.MaxFaults = 3, 1, 1
	const want = "ac56f1436d2cfdc8bd37dc0672dc5a460d3eb4fc41d272329174235359fe466b"
	if got := drawsFingerprint(300, testProfile(), sparse); got != want {
		t.Fatalf("the draws of crash-free profiles changed: fingerprint %s, want %s", got, want)
	}
}

func drawsFingerprint(seeds uint64, ps ...Profile) string {
	h := sha256.New()
	for _, p := range ps {
		for seed := range seeds {
			s := GenScenario(seed, p)
			fmt.Fprintf(h, "%d %d %v %v", seed, s.Nodes, s.Topology, s.Ops)
			for _, f := range s.Faults {
				fmt.Fprintf(h, " {%d %d %s %v %d %d %v}", f.At, f.Until, f.Kind, f.P, f.MinD, f.MaxD, f.Group)
			}
			fmt.Fprintln(h)
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// With crash windows in the profile, every window is well formed and keeps
// apart from its node's other windows, and ops are placed by how their node
// ends the run. A node alive at the end has ops only after its last window:
// an op of an earlier incarnation can legally die with it, yet the oracles
// count it as a live node's. A node dead at the end may have ops whenever it
// was up: the oracles already treat its updates as possibly lost. Nobody has
// ops while down.
func TestGenScenarioPlacesOpsByHowANodeEnds(t *testing.T) {
	p := testProfile()
	p.FaultKinds = []FaultKind{FaultCrash, FaultCrash, FaultCrash, FaultDrop}
	p.MaxFaults = 8
	p.NodeDeathP = 0.25
	var restarts, deaths, beforeDeath, afterRestart, twice int
	for seed := range uint64(300) {
		s := GenScenario(seed, p)
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("seed %d: the generated scenario is invalid: %v\n%+v", seed, r, s)
				}
			}()
			validateScenario(s)
		}()

		windows := map[int][]FaultEntry{}
		for _, f := range s.Faults {
			if f.Kind != FaultCrash {
				continue
			}
			if f.Node < 0 || f.Node >= s.Nodes || f.At < 0 || f.At >= s.Horizon || f.Until <= f.At ||
				(f.Until > s.Horizon && f.Until != s.Horizon+1) {
				t.Fatalf("seed %d: malformed crash window %+v over %d nodes, horizon %d", seed, f, s.Nodes, s.Horizon)
			}
			if f.Until > s.Horizon {
				deaths++
			} else {
				restarts++
			}
			windows[f.Node] = append(windows[f.Node], f)
		}
		for n, ws := range windows {
			slices.SortFunc(ws, func(a, b FaultEntry) int { return cmp.Compare(a.At, b.At) })
			for i := 1; i < len(ws); i++ {
				if ws[i].At <= ws[i-1].Until {
					t.Fatalf("seed %d: the windows of n%d meet: %+v", seed, n, ws)
				}
			}
			if len(ws) > 1 {
				twice++
			}
		}

		for _, op := range s.Ops {
			ws := windows[op.Node]
			for _, w := range ws {
				if op.At >= w.At && op.At < w.Until {
					t.Fatalf("seed %d: op %+v falls while its node is down %+v", seed, op, w)
				}
			}
			if len(ws) == 0 {
				continue
			}
			if last := ws[len(ws)-1]; last.Until > s.Horizon {
				beforeDeath++
			} else if op.At < last.Until {
				t.Fatalf("seed %d: op %+v of a node alive at the end comes before its last restart at %d", seed, op, last.Until)
			} else {
				afterRestart++
			}
		}
	}
	for what, n := range map[string]int{
		"restart windows": restarts, "death windows": deaths, "ops before a death": beforeDeath,
		"ops after a restart": afterRestart, "nodes with two windows": twice,
	} {
		if n == 0 {
			t.Errorf("300 seeds drew no %s", what)
		}
	}
}

// The share of crashes the node never comes back from is the profile's: at
// zero every crash window heals, at one every crash window is a death, and a
// value outside [0, 1] is refused.
func TestGenScenarioDrawsDeathsByTheProfile(t *testing.T) {
	p := testProfile()
	p.FaultKinds = []FaultKind{FaultCrash}
	for _, death := range []float64{0, 1} {
		p.NodeDeathP = death
		windows := 0
		for seed := range uint64(100) {
			for _, f := range GenScenario(seed, p).Faults {
				windows++
				if dies := f.Until > p.Horizon; dies != (death == 1) {
					t.Fatalf("NodeDeathP %v, seed %d: window %+v dies=%v", death, seed, f, dies)
				}
			}
		}
		if windows == 0 {
			t.Fatalf("NodeDeathP %v: 100 seeds drew no crash window", death)
		}
	}
	for _, bad := range []float64{-0.1, 1.1, math.NaN()} {
		func() {
			defer func() {
				if msg, _ := recover().(string); !strings.HasPrefix(msg, "simtest:") {
					t.Fatalf("GenScenario accepted NodeDeathP %v", bad)
				}
			}()
			p.NodeDeathP = bad
			GenScenario(1, p)
		}()
	}
}

// The report timing belongs to the profile's world and is copied as is: it
// draws nothing, so a profile that differs only in it generates the same
// scenarios otherwise.
func TestGenScenarioCopiesTheReportTiming(t *testing.T) {
	p, q := testProfile(), testProfile()
	q.AsyncDeliveryP = 0.7
	for seed := uint64(1); seed <= 20; seed++ {
		a, b := GenScenario(seed, p), GenScenario(seed, q)
		if b.AsyncDeliveryP != 0.7 {
			t.Fatalf("seed %d: AsyncDeliveryP = %v, want the profile's 0.7", seed, b.AsyncDeliveryP)
		}
		b.AsyncDeliveryP = 0
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("seed %d: the report timing changed the draws:\n %+v\n %+v", seed, a, b)
		}
	}
}

func TestGenScenarioUsesTheTopologyHook(t *testing.T) {
	p := testProfile()
	p.TopoGen = func(r *rand.Rand, nodes int) [][2]int {
		line := make([][2]int, 0, nodes-1)
		for i := 0; i < nodes-1; i++ {
			line = append(line, [2]int{i, i + 1}) // connected by construction
		}
		return line
	}
	s := GenScenario(7, p)
	if len(s.Topology) != s.Nodes-1 {
		t.Fatalf("line over %d nodes should carry %d edges, got %v", s.Nodes, s.Nodes-1, s.Topology)
	}
	for _, e := range s.Topology {
		if e[0] < 0 || e[0] >= s.Nodes || e[1] < 0 || e[1] >= s.Nodes || e[0] == e[1] {
			t.Fatalf("invalid edge %v for %d nodes", e, s.Nodes)
		}
	}
}

func TestGenScenarioRejectsADisconnectedTopology(t *testing.T) {
	p := testProfile()
	p.NodesMin, p.NodesMax = 4, 4
	p.TopoGen = func(r *rand.Rand, nodes int) [][2]int {
		return [][2]int{{0, 1}, {2, 3}} // two islands — delivery oracles would false-fail
	}
	defer func() {
		if recover() == nil {
			t.Fatal("GenScenario accepted a disconnected topology")
		}
	}()
	GenScenario(1, p)
}

// A partition group must be a sample of ALL nodes, not a permutation of the
// first len(group) indexes — this pins the sampling range.
func TestGenScenarioPartitionGroupsSampleAllNodes(t *testing.T) {
	p := testProfile()
	p.NodesMin, p.NodesMax = 5, 5
	p.FaultKinds = []FaultKind{FaultPartition}
	seen := false
	for seed := range uint64(100) {
		for _, f := range GenScenario(seed, p).Faults {
			for _, n := range f.Group {
				if n >= len(f.Group) { // unreachable under prefix-only sampling
					seen = true
				}
			}
		}
	}
	if !seen {
		t.Fatal("across 100 seeds every partition group was a permutation of {0..len-1}: " +
			"the sampler never reaches higher node indexes")
	}
}

// graphIsConnected is a general utility: hand-written showcase topologies may
// be any size. This connected 8-node graph drives the union-find tree deep
// enough that a single path-halving step no longer reaches the root — found
// by adversarial search against a BFS reference.
func TestGraphIsConnectedOnADeepUnionFindTree(t *testing.T) {
	g := [][2]int{{3, 7}, {0, 6}, {1, 5}, {2, 4}, {1, 7}, {0, 2}, {2, 3}, {4, 7}}
	if !graphIsConnected(8, g) {
		t.Fatal("a connected 8-node graph was reported disconnected: " +
			"find must loop path-halving up to the root, a single step is not enough")
	}
}

func TestGenScenarioIsDeterministic(t *testing.T) {
	p := testProfile()
	a := GenScenario(42, p)
	b := GenScenario(42, p)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed produced different scenarios:\n%+v\nvs\n%+v", a, b)
	}
}

func TestGenScenarioVariesWithSeed(t *testing.T) {
	p := testProfile()
	a := GenScenario(42, p)
	b := GenScenario(43, p)
	if reflect.DeepEqual(a, b) {
		t.Fatal("different seeds produced identical scenarios")
	}
}

func TestGenScenarioStaysWithinTheProfile(t *testing.T) {
	p := testProfile()
	for seed := range uint64(50) {
		s := GenScenario(seed, p)

		if s.Seed != seed {
			t.Fatalf("seed %d: scenario records Seed=%d", seed, s.Seed)
		}
		if s.Nodes < p.NodesMin || s.Nodes > p.NodesMax {
			t.Fatalf("seed %d: Nodes=%d outside [%d,%d]", seed, s.Nodes, p.NodesMin, p.NodesMax)
		}
		if s.Interval != p.Interval || s.Horizon != p.Horizon || s.Settle != p.Settle {
			t.Fatalf("seed %d: timing fields diverge from the profile: %+v", seed, s)
		}
		if !reflect.DeepEqual(s.Topology, FullMesh(s.Nodes)) {
			t.Fatalf("seed %d: no TopoGen in the profile, but Topology=%v is not the full mesh over %d nodes",
				seed, s.Topology, s.Nodes)
		}

		if len(s.Ops) > p.MaxOps {
			t.Fatalf("seed %d: %d ops > MaxOps %d", seed, len(s.Ops), p.MaxOps)
		}
		for i, op := range s.Ops {
			if op.At < 0 || op.At > s.Horizon {
				t.Fatalf("seed %d: op %d at %d outside the active phase [0,%d]", seed, i, op.At, s.Horizon)
			}
			if op.Node < 0 || op.Node >= s.Nodes {
				t.Fatalf("seed %d: op %d targets node %d of %d", seed, i, op.Node, s.Nodes)
			}
			if op.Op == "" {
				t.Fatalf("seed %d: op %d is empty", seed, i)
			}
		}

		if len(s.Faults) > p.MaxFaults {
			t.Fatalf("seed %d: %d faults > MaxFaults %d", seed, len(s.Faults), p.MaxFaults)
		}
		for i, f := range s.Faults {
			if f.At < 0 || f.Until <= f.At || f.Until > s.Horizon {
				t.Fatalf("seed %d: fault %d window [%d,%d) outside the active phase [0,%d]",
					seed, i, f.At, f.Until, s.Horizon)
			}
			switch f.Kind {
			case FaultDrop, FaultDup, FaultAckLost:
				if f.P <= 0 || f.P > 1 {
					t.Fatalf("seed %d: fault %d (%s) has P=%v outside (0,1]", seed, i, f.Kind, f.P)
				}
			case FaultDelay:
				if f.MinD < 1 || f.MaxD < f.MinD {
					t.Fatalf("seed %d: fault %d delay bounds [%d,%d] invalid", seed, i, f.MinD, f.MaxD)
				}
			case FaultPartition:
				if len(f.Group) == 0 || len(f.Group) >= s.Nodes {
					t.Fatalf("seed %d: fault %d partition group of %d nodes is not a proper subset of %d",
						seed, i, len(f.Group), s.Nodes)
				}
				for _, n := range f.Group {
					if n < 0 || n >= s.Nodes {
						t.Fatalf("seed %d: fault %d partition names node %d of %d", seed, i, n, s.Nodes)
					}
				}
			}
		}
	}
}
