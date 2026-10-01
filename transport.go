package artel

import (
	"context"
	"fmt"
)

// Kind tags what a message asks the receiver to do.
type Kind uint8

const (
	// KindPush carries a serialized delta-state in Payload; the receiver merges
	// it. A full state is just the "extreme" delta, so a single push covers both
	// steady-state gossip (a small delta) and a state transfer (the whole state).
	KindPush Kind = iota

	// KindPull asks the receiver to send its full state back (Payload is empty).
	// A node sends it when it starts and whenever it finds it has missed
	// something; each peer answers with a push of its full state.
	KindPull

	// KindAck tells the sender how far the receiver has merged its pushes: up
	// to Hi. Payload is empty.
	KindAck
)

func (k Kind) String() string {
	switch k {
	case KindPush:
		return "push"
	case KindPull:
		return "pull"
	case KindAck:
		return "ack"
	default:
		return fmt.Sprintf("Kind(%d)", k)
	}
}

// Message is one gossip datagram. Transports carry it whole and never
// interpret it: Payload is an OPAQUE serialized delta-state (a Codec's
// output), and the header fields are the protocol's own bookkeeping. An
// incarnation is one run of a node: a node draws a fresh epoch every time it
// starts.
type Message struct {
	From      string
	Kind      Kind
	Epoch     uint64 // the sender's incarnation
	PeerEpoch uint64 // the receiver's incarnation as sender knows it; 0 = unknown
	Lo, Hi    uint64 // the span of the sender's deltas a push carries; an ack uses Hi alone
	Payload   []byte
}

// Handler consumes an inbound message. The engine registers one via Start, and
// the transport calls it once per received message.
type Handler func(ctx context.Context, m Message) error

// Transport is a node's link to its peers. It is the seam between the
// anti-entropy engine and the outside world: the engine is generic over []byte
// and never learns transport details. Implementations must tolerate Send being
// called from several goroutines at once (the gossip loop and an inbound
// handler answering a pull both send).
type Transport interface {
	// Send hands m to the network for the peer named peerID. nil means the
	// network took the message; an error means it did not (unknown peer, a
	// failed hand-off, ctx done). Send need not wait for the peer to process
	// the message: it may return as soon as the network has accepted it, and
	// any reply (an ack, a pull's answer) arrives later as a separate inbound
	// message. A message arrives whole or not at all, and only at its
	// addressee; it may be lost, duplicated, delayed or reordered.
	Send(ctx context.Context, peerID string, m Message) error

	ID() string

	// Peers lists the ids this node gossips to.
	Peers() []string

	// Serve begins delivering inbound messages to h, one call per message. It
	// is NON-blocking: it returns once the node is ready to receive (e.g. the
	// socket is bound), so the caller does not need its own goroutine. An
	// error h returns may reach the sender, or may not.
	Serve(h Handler) error

	// Close stops serving and releases resources.
	Close() error
}
