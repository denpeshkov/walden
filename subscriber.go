// Package walden implements a PostgreSQL logical decoding receiver.
package walden

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// Options configures a [Subscriber].
type Options struct {
	// Logger used by the subscriber.
	// Defaults to [slog.Default].
	Logger *slog.Logger

	// StandbyTimeout is the interval between standby status updates sent to the server.
	// Defaults to 10 seconds.
	StandbyTimeout time.Duration
}

// Subscriber streams messages from a PostgreSQL logical replication slot.
type Subscriber struct {
	conn           *pgconn.PgConn
	slotName       string
	logger         *slog.Logger
	standbyTimeout time.Duration
	msgs           chan Message
	started        atomic.Bool
}

// NewSubscriber creates a new configured [Subscriber].
//
// Passed `conn` must be opened with `replication=database` query parameter.
// A publication with `slotName` must be created on the target database.
func NewSubscriber(conn *pgconn.PgConn, slotName string, opts *Options) *Subscriber {
	if opts == nil {
		opts = &Options{}
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("slot_name", slotName)

	standbyTimeout := opts.StandbyTimeout
	if standbyTimeout <= 0 {
		standbyTimeout = 10 * time.Second
	}

	return &Subscriber{
		conn:           conn,
		slotName:       slotName,
		logger:         logger,
		standbyTimeout: standbyTimeout,
		msgs:           make(chan Message, 1),
	}
}

// Messages returns delivered messages.
// The channel is closed when [Subscriber.Run] returns.
func (s *Subscriber) Messages() <-chan Message {
	return s.msgs
}

// Run runs the subscriber.
// Run blocks until the provided context is cancelled or an error occurs.
func (s *Subscriber) Run(ctx context.Context) error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("subscriber already started")
	}

	defer close(s.msgs)

	if _, err := pglogrepl.CreateReplicationSlot(ctx, s.conn, s.slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{}); err != nil {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != pgerrcode.DuplicateObject {
			return fmt.Errorf("create replication slot: %w", err)
		}
		s.logger.WarnContext(context.WithoutCancel(ctx), "replication slot already exists")
	}

	var (
		// The commit LSN of the transaction currently being received.
		// It's used in Message.ID for consumer and SHOULD NOT be send back to the primary, as it's not yet applied by us.
		commitLSN pglogrepl.LSN
		// The position past the last WAL byte that we successfully applied (ACK-ed).
		// Should be send back to the primary to move WAL forward.
		appliedLSN pglogrepl.LSN
	)

	// Note that we send LSN=0/0 on startup, because we don't durably store our last applied LSN.
	// It might cause primary to keep WAL unnecessarily, but otherwise shouldn't cause much damage.
	if err := pglogrepl.StartReplication(ctx, s.conn, s.slotName, appliedLSN, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			"proto_version '1'", // We don't use any v2+ features (e.g. streaming).
			fmt.Sprintf("publication_names '%s'", s.slotName), // We must specify publication_names, even though we only use pg_logical_emit_message.
			"messages 'true'",
		},
	}); err != nil {
		return fmt.Errorf("start replication: %w", err)
	}

	standbyDeadline := time.Now().Add(s.standbyTimeout)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// TODO: handle reconnection

		if time.Now().After(standbyDeadline) {
			if err := s.sendStandbyStatusUpdate(ctx, appliedLSN); err != nil {
				return fmt.Errorf("send standby status update: %w", err)
			}
			standbyDeadline = time.Now().Add(s.standbyTimeout)
		}

		rctx, cancel := context.WithTimeout(ctx, s.standbyTimeout)
		rawMsg, err := s.conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) {
				// We timed out waiting for data. Send keepalive on the next iteration.
				continue
			}
			return fmt.Errorf("receive message from postgresql: %w", err)
		}

		if errMsg, ok := rawMsg.(*pgproto3.ErrorResponse); ok {
			return fmt.Errorf("postgresql wal error: %s (code %s)", errMsg.Message, errMsg.Code)
		}
		cd, ok := rawMsg.(*pgproto3.CopyData)
		if !ok {
			s.logger.WarnContext(ctx, fmt.Sprintf("received unexpected message: %T", rawMsg))
			continue
		}
		if len(cd.Data) == 0 {
			continue
		}

		switch cd.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(cd.Data[1:])
			if err != nil {
				return fmt.Errorf("parse keepalive message: %w", err)
			}
			s.logger.DebugContext(ctx, "received primary keepalive message", "server_wal_end_lsn", pkm.ServerWALEnd)
			// Every delivered message is already ACK-ed at this point (delivery blocks until ACK),
			// so everything up to ServerWALEnd is applied. Advancing here prevents the slot from
			// retaining WAL on databases where most transactions carry no messages: pgoutput skips
			// such transactions entirely and only keepalives report progress.
			if pkm.ServerWALEnd > appliedLSN {
				appliedLSN = pkm.ServerWALEnd
			}
			if pkm.ReplyRequested {
				standbyDeadline = time.Time{} // Send a standby status update on the next iteration.
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(cd.Data[1:])
			if err != nil {
				return fmt.Errorf("parse xlog data message: %w", err)
			}
			walMsg, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				return fmt.Errorf("parse wal data: %w", err)
			}

			switch walMsg := walMsg.(type) {
			case *pglogrepl.BeginMessage:
				s.logger.DebugContext(ctx, "received begin message", "xid", walMsg.Xid, "final_lsn", walMsg.FinalLSN)
				commitLSN = walMsg.FinalLSN // The final_lsn is the same as the commit_lsn.
			case *pglogrepl.LogicalDecodingMessage:
				if commitLSN == 0 {
					continue
				}
				s.logger.DebugContext(ctx, "received logical decoding message", "lsn", walMsg.LSN, "commit_lsn", commitLSN)

				msg := Message{
					Prefix:    walMsg.Prefix,
					Data:      bytes.Clone(walMsg.Content),
					CommitLSN: commitLSN,
					LSN:       walMsg.LSN,
					ack:       make(chan struct{}, 1),
				}

				// Send to consumer.
				select {
				case s.msgs <- msg:
				case <-ctx.Done():
					return ctx.Err()
				}

				// Wait for ACK.
			Loop:
				for {
					select {
					case <-msg.ack:
						appliedLSN = walMsg.LSN + 1
						break Loop
					case <-time.After(s.standbyTimeout):
						if err := s.sendStandbyStatusUpdate(ctx, appliedLSN); err != nil {
							s.logger.ErrorContext(ctx, "failed to send standby status update", "error", err)
						}
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			case *pglogrepl.CommitMessage:
				s.logger.DebugContext(ctx, "received commit message", "commit_lsn", walMsg.CommitLSN)
				appliedLSN = walMsg.TransactionEndLSN // The whole transaction is applied; safe because delivery blocks until ACK.
			}
		}
	}
}

func (s *Subscriber) sendStandbyStatusUpdate(ctx context.Context, appliedLSN pglogrepl.LSN) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pglogrepl.SendStandbyStatusUpdate(ctx, s.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: appliedLSN, // The location of the last WAL byte + 1 received and written to disk in the standby.
		WALFlushPosition: appliedLSN, // The location of the last WAL byte + 1 flushed to disk in the standby.
		WALApplyPosition: appliedLSN, // The location of the last WAL byte + 1 applied in the standby.
	}); err != nil {
		return fmt.Errorf("send standby status update: %w", err)
	}
	s.logger.DebugContext(ctx, "send standby status update", "write_lsn", appliedLSN, "flush_lsn", appliedLSN, "apply_lsn", appliedLSN)
	return nil
}

// DropSlot drops a logical replication slot.
//
// Passed `conn` must be opened with `replication=database` query parameter and must not be in use by [Subscriber].
func DropSlot(ctx context.Context, conn *pgconn.PgConn, slotName string) error {
	if err := pglogrepl.DropReplicationSlot(ctx, conn, slotName, pglogrepl.DropReplicationSlotOptions{}); err != nil {
		return fmt.Errorf("drop replication slot: %w", err)
	}
	return nil
}
