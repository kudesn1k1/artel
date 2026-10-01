package causal_test

import (
	"math/rand/v2"
	"testing"

	"github.com/kudesn1k1/artel/internal/replicatest"
)

// The OR-Set keeps the contract every replica type of the library shares: it
// changes its live state in place and hands out only snapshots that never
// move afterwards, Merge neither changes nor keeps its argument, Merge says
// truthfully whether the state changed, and a delta it refuses leaves the
// state as it was. The shared suite checks it over random histories with loss
// and repeats, which is also where refusals come from. Run with -race: the
// concurrent part exists to catch data races.

const contractSeeds = 50

func TestORSetKeepsTheReplicaContract(t *testing.T) {
	s := replicatest.Subject[orsetState, *orset]{
		New:    newSet,
		Encode: codec.Encode,
		Ops: []func(*orset, *rand.Rand){
			func(r *orset, rnd *rand.Rand) { r.Add(elements[rnd.IntN(len(elements))]) },
			func(r *orset, rnd *rand.Rand) { r.Remove(elements[rnd.IntN(len(elements))]) },
		},
		Refuses: true,
	}
	if err := replicatest.Check(s, contractSeeds); err != nil {
		t.Fatal(err)
	}
	if err := replicatest.Concurrent(s); err != nil {
		t.Fatal(err)
	}
}
