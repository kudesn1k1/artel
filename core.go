package artel

// Envelope is an intent to send: a Core never performs I/O, it asks its
// runtime (shell) to.
type Envelope struct {
	To  string
	Msg Message
}

// Core is the sans-IO protocol state machine: single-threaded, no clocks,
// no goroutines. Shells (a production engine later, the simtest
// scheduler now) feed it events and execute the envelopes it returns.
type Core interface {
	Tick() []Envelope

	// Deliver hands the core one inbound message and returns the envelopes it
	// wants sent in response. An error means the message was not applied; it
	// is for the shell's log, and the core never counts on the sender learning
	// it.
	Deliver(msg Message) ([]Envelope, error)

	// SendResult reports the outcome of one envelope. The envelope is not handed
	// back: a core keeps its own in-flight state. (to, kind) is unambiguous only
	// under at most one outstanding send per peer per kind.
	SendResult(to string, kind Kind, err error)
}
