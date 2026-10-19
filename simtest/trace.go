package simtest

import (
	"maps"
	"slices"
)

// EventKind names one applied step of a simulation run.
type EventKind string

const (
	EventTick       EventKind = "tick"
	EventOp         EventKind = "op"
	EventSend       EventKind = "send"
	EventDeliver    EventKind = "deliver"
	EventDrop       EventKind = "drop"
	EventDup        EventKind = "dup"
	EventSendResult EventKind = "sendresult"
	EventCrash      EventKind = "crash"
	EventRestart    EventKind = "restart"
	EventObserve    EventKind = "observe"
)

// Event is one applied step. Fields are declared in their canonical order,
// which is the order they take on the wire.
//
// Seq is the ordinal of the event in the trace (0-based, monotone) — a
// stable identity that does not leak scheduler internals.
//
// Node and Peer are protocol ids ("n0".."n{k-1}", the stable "n%d" mapping of
// scenario indexes): the trace records protocol history, and the protocol
// addresses peers by string. Node is the node in whose history the event
// lives: the actor for tick/op/send/crash/restart, the receiver for deliver,
// the sender learning the outcome for sendresult, and the sender whose
// message the network dropped or duplicated for drop/dup (a verdict on a send
// keeps the send's shape). Peer is empty when the event has no counterparty.
type Event struct {
	T    Dur       `json:"t"`
	Seq  uint64    `json:"seq"`
	Kind EventKind `json:"kind"`
	Node string    `json:"node"`
	Peer string    `json:"peer,omitempty"`
	// MsgKind and Size describe a carried message without interpreting it:
	// the harness is CRDT-blind, payload bytes are reproduced by the
	// seed, and size alone separates a full-state answer from a small delta.
	MsgKind string `json:"msg_kind,omitempty"` // artel kind on the wire: "push", "pull" or "ack"
	Size    int    `json:"size,omitempty"`     // payload bytes
	// Epoch, PeerEpoch, Lo and Hi copy the carried message's header, so a
	// reader sees which run of deltas went where, and for which incarnation,
	// without decoding a payload.
	Epoch     uint64 `json:"epoch,omitempty"`
	PeerEpoch uint64 `json:"peer_epoch,omitempty"`
	Lo        uint64 `json:"lo,omitempty"`
	Hi        uint64 `json:"hi,omitempty"`
	// Inc is the incarnation a lifecycle row is about: the one that died on
	// crash, the one that started on restart.
	Inc int `json:"inc,omitempty"`
	// Sent links a row about a message (deliver, drop, dup, sendresult) to the
	// send row it is about: that send's Seq. A send is never row 0 — every
	// trace opens with a tick or a crash — so zero means "not about a
	// message". Every send has exactly one sendresult, except one whose
	// sender crashed before the outcome came: that outcome is gone, it never
	// reaches a later incarnation.
	Sent uint64 `json:"sent,omitempty"`
	Op   string `json:"op,omitempty"`
	Err  string `json:"err,omitempty"`
}

// Trace is the append-only log of one run: the replay artifact, the oracle
// input and the timeline export are all this one object.
type Trace struct {
	Events []Event
}

func (t *Trace) add(e Event) int {
	e.Seq = uint64(len(t.Events))
	t.Events = append(t.Events, e)
	return len(t.Events) - 1
}

// History distils the trace for oracles: the nodes (one observe row each),
// the accepted ops with the incarnation that applied each, every send, every
// delivery with its send link and the receiver's refusal, the nodes whose
// last lifecycle row is a crash, the nodes that ever restarted, and the
// instant of the observe rows.
func (t Trace) History() History {
	nodes := make(map[string]struct{})
	down := make(map[string]bool)
	restarted := make(map[string]struct{})
	restarts := make(map[string]int)
	h := History{
		Ops:        make([]Op, 0, len(t.Events)),
		Sends:      make([]Send, 0, len(t.Events)),
		Deliveries: make([]Delivery, 0, len(t.Events)),
	}

	for _, ev := range t.Events {
		switch ev.Kind {
		case EventObserve:
			nodes[ev.Node] = struct{}{}
			h.End = ev.T
		case EventOp:
			if ev.Err == "" {
				h.Ops = append(h.Ops, Op{T: ev.T, Seq: ev.Seq, Node: ev.Node, Op: ev.Op, Inc: 1 + restarts[ev.Node]})
			}
		case EventSend:
			h.Sends = append(h.Sends, Send{T: ev.T, Seq: ev.Seq, From: ev.Node, To: ev.Peer, Kind: ev.MsgKind})
		case EventDeliver:
			h.Deliveries = append(h.Deliveries, Delivery{T: ev.T, Seq: ev.Seq, Sent: ev.Sent, From: ev.Peer, To: ev.Node, Kind: ev.MsgKind, Err: ev.Err})
		case EventCrash:
			down[ev.Node] = true
		case EventRestart:
			down[ev.Node] = false
			restarted[ev.Node] = struct{}{}
			restarts[ev.Node]++
		}
	}

	h.Nodes = slices.Sorted(maps.Keys(nodes))
	h.Restarted = slices.Sorted(maps.Keys(restarted))
	for n, d := range down {
		if d {
			h.Crashed = append(h.Crashed, n)
		}
	}
	slices.Sort(h.Crashed)
	return h
}
