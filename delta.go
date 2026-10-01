package artel

// StateReplica is a CRDT replica. State returns its convergent state — the
// join-semilattice element that travels and merges — excluding replica-local
// machinery. Merge folds an incoming state into the receiver in
// place.
//
// A replica owns its state: it changes it in place, and nothing it hands out
// shares memory with it. Every value State returns is a snapshot that later
// operations and merges leave as it was. Merge only reads its argument — it
// neither changes it nor keeps any part of it — so the same value can be
// merged into other replicas or sent on afterwards.
type StateReplica[S any] interface {
	State() S

	// Merge reports whether the state changed and whether the replica could
	// apply other at all. changed is true exactly when the state after the
	// merge differs from the state before, so merging what the replica
	// already holds reports false. A replica that cannot apply other returns
	// an error and leaves its state as it was.
	Merge(other S) (changed bool, err error)
}

// DeltaReplica is a delta-state CRDT replica. On top of the full-state contract
// (State/Merge) it exposes the delta-group accumulated by local delta-mutations,
// so the anti-entropy layer can ship small deltas instead of the whole state.
//
// Merge is the join and serves BOTH incoming payloads: a full State (first
// contact / state transfer) and a Delta (steady-state gossip) are both elements
// of the same join-semilattice S, so a single Merge handles either.
type DeltaReplica[S DeltaState[S]] interface {
	StateReplica[S]

	// Delta returns the changes applied locally since the last FlushDelta,
	// joined into one state rather than kept as a list: repeated increments,
	// for instance, collapse into a single entry. Like State, it returns a
	// snapshot that later operations leave as it was.
	Delta() S

	// FlushDelta returns those changes and starts collecting anew. The
	// returned value belongs to the caller: the replica never touches it
	// again. The engine calls it once per gossip round.
	FlushDelta() S
}

// DeltaState is the state of a delta-state CRDT: an element of a
// join-semilattice, so a full state and any delta of it are the same type and
// merge the same way.
type DeltaState[S any] interface {
	// Join merges two states into a new one. It is commutative, associative
	// and idempotent, leaves both arguments as they were, and returns a value
	// that shares no memory with either of them.
	Join(S) S

	// IsBottom reports whether the state holds nothing at all.
	IsBottom() bool
}
