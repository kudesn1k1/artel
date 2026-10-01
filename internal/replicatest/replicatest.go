// Package replicatest checks the contract every replica type of the library
// keeps. A replica owns its live state and changes it in place; everything it
// hands out is a snapshot that later operations and merges never touch; Merge
// only reads its argument, neither changing nor keeping any part of it; Merge
// tells the truth about whether the state changed; an input the replica
// refuses leaves the state as it was; and FlushDelta hands out exactly the
// changes Delta was showing.
//
// A type plugs in through a Subject. Check and Concurrent return the first
// broken promise instead of failing a test, so the suite can be pointed at
// deliberately broken replicas to show that it catches them.
package replicatest

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"

	"github.com/kudesn1k1/artel"
)

// Subject describes a replica type to the suite.
type Subject[S artel.DeltaState[S], R artel.DeltaReplica[S]] struct {
	// New returns an empty replica owned by id.
	New func(id string) R

	// Encode turns a state into bytes. It must be canonical — equal states
	// encode to equal bytes — since the suite compares states by their bytes.
	Encode func(S) ([]byte, error)

	// Ops are the type's local mutations. The suite picks one at random and
	// hands it the run's random source to draw its arguments from.
	Ops []func(r R, rnd *rand.Rand)

	// Refuses says the type refuses an input that skips ahead of what the
	// replica holds. Such a type must refuse at least once over the seeds of
	// a Check; any other type must never refuse.
	Refuses bool
}

const (
	replicas = 3
	steps    = 200
)

// Check runs one random history per seed in [0, seeds) over a few replicas
// of the subject: local operations, deltas flushed into a network that loses
// and repeats them, and full states merged across. It returns the first
// broken promise, naming the seed and the step.
func Check[S artel.DeltaState[S], R artel.DeltaReplica[S]](s Subject[S, R], seeds int) error {
	refusals := 0
	for seed := range uint64(seeds) {
		n, err := checkSeed(s, seed)
		if err != nil {
			return err
		}
		refusals += n
	}
	if s.Refuses && refusals == 0 {
		return fmt.Errorf("the subject says it refuses inputs that skip ahead, yet %d seeds refused nothing", seeds)
	}
	return nil
}

// checkSeed runs the history drawn from seed and returns how many merges the
// subject refused on the way.
func checkSeed[S artel.DeltaState[S], R artel.DeltaReplica[S]](s Subject[S, R], seed uint64) (int, error) {
	h := &history[S, R]{s: s, seed: seed, rnd: rand.New(rand.NewPCG(seed, seed^0x5eed))}
	err := h.run()
	return h.refusals, err
}

// kept is a value the suite has seen leave a replica or enter a Merge,
// together with its bytes at that moment.
type kept[S any] struct {
	what  string
	value S
	bytes []byte
}

type history[S artel.DeltaState[S], R artel.DeltaReplica[S]] struct {
	s        Subject[S, R]
	seed     uint64
	rnd      *rand.Rand
	reps     []R
	step     int
	inFlight []S
	kept     []kept[S]
	refusals int
}

func (h *history[S, R]) run() error {
	for i := range replicas {
		h.reps = append(h.reps, h.s.New(fmt.Sprintf("r%d", i)))
	}
	for h.step = range steps {
		if err := h.next(); err != nil {
			return fmt.Errorf("seed %d, step %d: %w", h.seed, h.step, err)
		}
	}
	for _, k := range h.kept {
		now, err := h.s.Encode(k.value)
		if err != nil {
			return fmt.Errorf("seed %d: encoding %s: %w", h.seed, k.what, err)
		}
		if !bytes.Equal(now, k.bytes) {
			return fmt.Errorf("seed %d: %s changed after it was taken:\n was %s\n now %s", h.seed, k.what, k.bytes, now)
		}
	}
	return nil
}

// next applies one random step to a random replica.
func (h *history[S, R]) next() error {
	i := h.rnd.IntN(replicas)
	r := h.reps[i]
	switch n := h.rnd.IntN(100); {
	case n < 40:
		h.s.Ops[h.rnd.IntN(len(h.s.Ops))](r, h.rnd)
		return nil
	case n < 55:
		shown, err := h.encode(r.Delta())
		if err != nil {
			return err
		}
		d := r.FlushDelta()
		flushed, err := h.encode(d)
		if err != nil {
			return err
		}
		if !bytes.Equal(flushed, shown) {
			return fmt.Errorf("r%d flushed a delta other than the one Delta showed just before:\n shown   %s\n flushed %s", i, shown, flushed)
		}
		h.inFlight = append(h.inFlight, d)
		return h.keep(fmt.Sprintf("the delta r%d flushed at step %d", i, h.step), d)
	case n < 60:
		return h.keep(fmt.Sprintf("the delta r%d returned at step %d", i, h.step), r.Delta())
	case n < 90:
		return h.deliver(i)
	default:
		from := h.rnd.IntN(replicas)
		st := h.reps[from].State()
		if err := h.keep(fmt.Sprintf("the state r%d returned at step %d", from, h.step), st); err != nil {
			return err
		}
		return h.merge(i, fmt.Sprintf("the state of r%d", from), st)
	}
}

// deliver takes a delta off the network and merges it into replica to. Most
// deltas leave the network once taken; the rest stay for a repeat, and some
// copies are lost on the way.
func (h *history[S, R]) deliver(to int) error {
	if len(h.inFlight) == 0 {
		return nil
	}
	k := h.rnd.IntN(len(h.inFlight))
	d := h.inFlight[k]
	if h.rnd.IntN(3) != 0 {
		h.inFlight = slices.Delete(h.inFlight, k, k+1)
	}
	if h.rnd.IntN(5) == 0 {
		return nil
	}
	return h.merge(to, "a delta", d)
}

func (h *history[S, R]) merge(to int, what string, x S) error {
	r := h.reps[to]
	arg, err := h.encode(x)
	if err != nil {
		return err
	}
	before, err := h.encode(r.State())
	if err != nil {
		return err
	}
	changed, mergeErr := r.Merge(x)
	after, err := h.encode(r.State())
	if err != nil {
		return err
	}
	now, err := h.encode(x)
	if err != nil {
		return err
	}

	moved := !bytes.Equal(before, after)
	switch {
	case !bytes.Equal(now, arg):
		return fmt.Errorf("merging %s into r%d changed the argument:\n was %s\n now %s", what, to, arg, now)
	case mergeErr != nil && !h.s.Refuses:
		return fmt.Errorf("merging %s into r%d was refused (%v), but the subject says it never refuses", what, to, mergeErr)
	case mergeErr != nil && changed:
		return fmt.Errorf("merging %s into r%d was refused (%v) and reported a change", what, to, mergeErr)
	case mergeErr != nil && moved:
		return fmt.Errorf("merging %s into r%d was refused (%v), yet the state changed:\n was %s\n now %s", what, to, mergeErr, before, after)
	case mergeErr == nil && changed != moved:
		return fmt.Errorf("merging %s into r%d reported changed=%v, but the state moved=%v:\n was %s\n now %s", what, to, changed, moved, before, after)
	}
	if mergeErr != nil {
		h.refusals++
	}
	h.kept = append(h.kept, kept[S]{what: fmt.Sprintf("%s merged into r%d at step %d", what, to, h.step), value: x, bytes: arg})
	return nil
}

func (h *history[S, R]) keep(what string, x S) error {
	b, err := h.encode(x)
	if err != nil {
		return err
	}
	h.kept = append(h.kept, kept[S]{what: what, value: x, bytes: b})
	return nil
}

func (h *history[S, R]) encode(x S) ([]byte, error) {
	b, err := h.s.Encode(x)
	if err != nil {
		return nil, fmt.Errorf("encoding: %w", err)
	}
	return b, nil
}

// Concurrent drives one replica from several goroutines at once: local
// operations, merges of another replica's deltas and state, and a reader that
// encodes whatever State, Delta and FlushDelta hand out after the replica has
// let go of its lock, the way an engine does. The violations it exists for
// are data races, which the race detector reports; on its own it returns only
// an encoding error.
func Concurrent[S artel.DeltaState[S], R artel.DeltaReplica[S]](s Subject[S, R]) error {
	const writers, rounds = 4, 300

	peer := s.New("peer")
	rnd := rand.New(rand.NewPCG(1, 2))
	var inputs []S
	for range 20 {
		s.Ops[rnd.IntN(len(s.Ops))](peer, rnd)
		inputs = append(inputs, peer.FlushDelta())
	}
	inputs = append(inputs, peer.State())

	r := s.New("r")
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(w), 3))
			for range rounds {
				s.Ops[rnd.IntN(len(s.Ops))](r, rnd)
			}
		})
	}
	wg.Go(func() {
		for i := range rounds {
			_, _ = r.Merge(inputs[i%len(inputs)])
		}
	})
	var encodeErr error
	wg.Go(func() {
		for range rounds {
			for _, x := range []S{r.State(), r.Delta(), r.FlushDelta()} {
				if _, err := s.Encode(x); err != nil {
					encodeErr = fmt.Errorf("encoding a value the replica handed out: %w", err)
					return
				}
			}
		}
	})
	wg.Wait()
	return encodeErr
}
