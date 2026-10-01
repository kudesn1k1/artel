package replicatest

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/kudesn1k1/artel"
)

// Calibration for the suite. An honest replica passes it, and every way of
// breaking the contract that the suite promises to catch fails the history of
// every seed tried. A suite that passed a broken replica would pass a broken
// type too, so a failure here means the suite has gone blind, not that a type
// is wrong.

// counts is the state of the test replica: one count per replica id.
type counts map[string]uint64

var _ artel.DeltaReplica[counts] = (*counter)(nil)

func (c counts) Join(o counts) counts {
	out := make(counts, len(c)+len(o))
	maps.Copy(out, c)
	for k, v := range o {
		out[k] = max(out[k], v)
	}
	return out
}

func (c counts) IsBottom() bool { return len(c) == 0 }

func encode(c counts) ([]byte, error) {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(c)) {
		fmt.Fprintf(&b, "%s=%d;", k, c[k])
	}
	return []byte(b.String()), nil
}

// flaw is one way to break the contract.
type flaw int

const (
	honest            flaw = iota
	liveState              // State hands out the live map
	liveDelta              // Delta hands out the delta map that later ops keep writing
	flushKeeps             // FlushDelta hands out its map and keeps writing into it
	adoptsArgument         // Merge adopts an input that covers its whole state instead of copying it
	alwaysChanged          // Merge reports a change every time
	neverChanged           // Merge never reports a change
	writesThenRefuses      // Merge refuses only after it has written
	deltaShowsState        // Delta shows the whole state instead of the changes
)

var errOdd = errors.New("refused: odd total")

// counter is a max-per-entry counter with every contract rule written out, so
// that each flaw breaks exactly one of them. A refusing counter refuses any
// input whose counts add up to an odd number.
type counter struct {
	id      string
	flaw    flaw
	refuses bool

	mu    sync.Mutex
	state counts
	delta counts
}

func (c *counter) State() counts {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.flaw == liveState {
		return c.state
	}
	return maps.Clone(c.state)
}

func (c *counter) Delta() counts {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.flaw {
	case liveDelta:
		return c.delta
	case deltaShowsState:
		return maps.Clone(c.state)
	}
	return maps.Clone(c.delta)
}

func (c *counter) FlushDelta() counts {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.delta
	if c.flaw != flushKeeps {
		c.delta = counts{}
	}
	return d
}

func (c *counter) Merge(o counts) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	odd := c.refuses && total(o)%2 == 1
	if odd && c.flaw != writesThenRefuses {
		return false, errOdd
	}
	if c.flaw == adoptsArgument && covers(o, c.state) {
		changed := !maps.Equal(o, c.state)
		c.state = o
		return changed, nil
	}
	changed := false
	for k, v := range o {
		if v > c.state[k] {
			c.state[k] = v
			changed = true
		}
	}
	switch {
	case odd:
		return false, errOdd
	case c.flaw == alwaysChanged:
		return true, nil
	case c.flaw == neverChanged:
		return false, nil
	}
	return changed, nil
}

func (c *counter) inc(n uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state[c.id] += n
	c.delta[c.id] = c.state[c.id]
}

func total(c counts) (sum uint64) {
	for _, v := range c {
		sum += v
	}
	return sum
}

// covers reports whether a holds at least every count of b.
func covers(a, b counts) bool {
	for k, v := range b {
		if a[k] < v {
			return false
		}
	}
	return true
}

func subject(f flaw, refuses, declared bool) Subject[counts, *counter] {
	return Subject[counts, *counter]{
		New: func(id string) *counter {
			return &counter{id: id, flaw: f, refuses: refuses, state: counts{}, delta: counts{}}
		},
		Encode: encode,
		Ops: []func(*counter, *rand.Rand){
			func(c *counter, rnd *rand.Rand) { c.inc(uint64(rnd.IntN(3) + 1)) },
		},
		Refuses: declared,
	}
}

const seeds = 20

func TestCheckPassesAnHonestReplica(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    Subject[counts, *counter]
	}{
		{"a replica that never refuses", subject(honest, false, false)},
		{"a replica that refuses and says so", subject(honest, true, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := Check(tc.s, seeds); err != nil {
				t.Fatal(err)
			}
			if err := Concurrent(tc.s); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCheckCatchesABrokenReplica(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    Subject[counts, *counter]
	}{
		{"State hands out the live state", subject(liveState, false, false)},
		{"Delta hands out the live delta", subject(liveDelta, false, false)},
		{"FlushDelta keeps writing into what it handed out", subject(flushKeeps, false, false)},
		{"Merge keeps its argument", subject(adoptsArgument, false, false)},
		{"Merge always reports a change", subject(alwaysChanged, false, false)},
		{"Merge never reports a change", subject(neverChanged, false, false)},
		{"Merge writes before it refuses", subject(writesThenRefuses, true, true)},
		{"Delta shows the state, not the changes", subject(deltaShowsState, false, false)},
		{"a replica that refuses without saying so", subject(honest, true, false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(seeds) {
				if _, err := checkSeed(tc.s, seed); err == nil {
					t.Fatalf("seed %d: Check passed a broken replica", seed)
				}
			}
		})
	}
}

// The promise to refuse is kept over a whole Check, not per history: a short
// history may happen to offer nothing to refuse.
func TestCheckCatchesAReplicaThatNeverRefusesAsPromised(t *testing.T) {
	if err := Check(subject(honest, false, true), seeds); err == nil {
		t.Fatal("Check passed a replica that says it refuses but never does")
	}
}
