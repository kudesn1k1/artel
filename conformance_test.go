package artel_test

import (
	"math/rand/v2"
	"testing"

	"github.com/kudesn1k1/artel"
	"github.com/kudesn1k1/artel/internal/replicatest"
)

// Every replica type of the library keeps one contract: it changes its live
// state in place and hands out only snapshots that never move afterwards,
// Merge neither changes nor keeps its argument, and Merge says truthfully
// whether the state changed. The shared suite checks it over random histories
// with loss and repeats; here the counters are plugged in. Run with -race:
// the concurrent part exists to catch data races.

const contractSeeds = 50

func requireContract[S artel.DeltaState[S], R artel.DeltaReplica[S]](t *testing.T, s replicatest.Subject[S, R]) {
	t.Helper()
	if err := replicatest.Check(s, contractSeeds); err != nil {
		t.Fatal(err)
	}
	if err := replicatest.Concurrent(s); err != nil {
		t.Fatal(err)
	}
}

func TestGCounterKeepsTheReplicaContract(t *testing.T) {
	requireContract(t, replicatest.Subject[artel.GCounterState, *artel.GCounter]{
		New:    artel.NewGCounter,
		Encode: artel.GCounterJSON().Encode,
		Ops: []func(*artel.GCounter, *rand.Rand){
			func(g *artel.GCounter, _ *rand.Rand) { g.Increment() },
			func(g *artel.GCounter, rnd *rand.Rand) { g.IncrementBy(uint64(rnd.IntN(5) + 1)) },
		},
	})
}

func TestPNCounterKeepsTheReplicaContract(t *testing.T) {
	requireContract(t, replicatest.Subject[artel.PNCounterState, *artel.PNCounter]{
		New:    artel.NewPNCounter,
		Encode: artel.PNCounterJSON().Encode,
		Ops: []func(*artel.PNCounter, *rand.Rand){
			func(p *artel.PNCounter, _ *rand.Rand) { p.Increment() },
			func(p *artel.PNCounter, _ *rand.Rand) { p.Decrement() },
			func(p *artel.PNCounter, rnd *rand.Rand) { p.IncrementBy(uint64(rnd.IntN(5) + 1)) },
			func(p *artel.PNCounter, rnd *rand.Rand) { p.DecrementBy(uint64(rnd.IntN(5) + 1)) },
		},
	})
}
