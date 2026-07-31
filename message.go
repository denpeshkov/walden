package walden

import (
	"fmt"

	"github.com/jackc/pglogrepl"
)

// Message is a logical decoding message delivered by [Subscriber].
type Message struct {
	// Prefix is the prefix passed when emitting a message.
	Prefix string
	// Data is the content of the message.
	Data []byte
	// CommitLSN is the LSN of the commit record.
	CommitLSN pglogrepl.LSN
	// LSN is the WAL position of the record that produced this message.
	LSN pglogrepl.LSN

	ack chan struct{}
}

// ID returns a unique identifier for this message.
// Messages returned from [Subscriber.Messages] are ordered in ascending order by this ID.
func (m Message) ID() string {
	return fmt.Sprintf("%016X/%016X", m.CommitLSN, m.LSN)
}

// Ack acknowledges the message.
func (m Message) Ack() {
	select {
	case m.ack <- struct{}{}:
	default:
	}
}
