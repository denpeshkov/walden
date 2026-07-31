package walden

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nalgeon/be"
)

func dropSlot(ctx context.Context, t *testing.T, conn *pgx.Conn, slotName string) {
	t.Helper()
	_, err := conn.Exec(ctx, "select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = $1 and active", slotName)
	be.Err(t, err, nil)

	deadline := time.After(3 * time.Second)
	for {
		_, err := conn.Exec(ctx, "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = $1", slotName)
		if err == nil {
			return
		}
		if !strings.Contains(err.Error(), "is active") {
			return
		}
		select {
		case <-deadline:
			t.Logf("warning: timed out waiting to drop slot %s", slotName)
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func setupTest(t *testing.T, name string) (*pgx.Conn, string) {
	t.Helper()

	connStr := os.Getenv("WALDEN_TEST_POSTGRESQL_URL")
	if connStr == "" {
		t.Skip("🚧 set WALDEN_TEST_POSTGRESQL_URL to run integration tests")
	}

	conn, err := pgx.Connect(t.Context(), connStr)
	be.Err(t, err, nil)

	slotName := "walden_" + name
	dropSlot(t.Context(), t, conn, slotName)

	t.Cleanup(func() {
		dropSlot(context.Background(), t, conn, slotName)
		_ = conn.Close(context.Background())
	})
	return conn, slotName
}

func newReplicationConn(t *testing.T, conn *pgx.Conn) *pgconn.PgConn {
	t.Helper()

	cfg, err := pgconn.ParseConfig(conn.Config().ConnString())
	be.Err(t, err, nil)

	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = make(map[string]string)
	}
	cfg.RuntimeParams["replication"] = "database"

	replConn, err := pgconn.ConnectConfig(t.Context(), cfg)
	be.Err(t, err, nil)

	t.Cleanup(func() { _ = replConn.Close(context.Background()) })
	return replConn
}

func runSubscriber(t *testing.T, conn *pgx.Conn, slot string, opts *Options) (sub *Subscriber, stop func()) {
	t.Helper()
	if opts == nil {
		opts = &Options{StandbyTimeout: 1 * time.Second}
	}
	rConn := newReplicationConn(t, conn)
	sub = NewSubscriber(rConn, slot, opts)

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- sub.Run(ctx) }()

	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-errCh:
			be.Err(t, err, nil, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Error("subscriber did not stop within 5s")
		}
		_ = rConn.Close(context.Background())
	})
	t.Cleanup(stop)

	waitForSlot(t, conn, slot)
	return sub, stop
}

func waitForSlot(t *testing.T, conn *pgx.Conn, slotName string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		var exists bool
		err := conn.QueryRow(t.Context(), "select exists(select 1 from pg_replication_slots where slot_name = $1)", slotName).Scan(&exists)
		be.Err(t, err, nil)
		if exists {
			return
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for replication slot")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func waitForSlotAdvance(t *testing.T, conn *pgx.Conn, slotName string, minLSN pglogrepl.LSN) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		var rawLSN string
		err := conn.QueryRow(t.Context(), "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1", slotName).Scan(&rawLSN)
		be.Err(t, err, nil, sql.ErrNoRows)

		lsn, err := pglogrepl.ParseLSN(rawLSN)
		if err == nil && lsn >= minLSN {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("slot %s did not advance to %s within %s", slotName, minLSN, 5*time.Second)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func emit(t *testing.T, conn *pgx.Conn, prefix, data string) {
	t.Helper()
	err := pgx.BeginFunc(t.Context(), conn, func(tx pgx.Tx) error {
		return Emit(t.Context(), tx, prefix, []byte(data))
	})
	be.Err(t, err, nil)
}

func collectMessages(t *testing.T, sub *Subscriber, n int) []Message {
	t.Helper()
	var msgs []Message
	deadline := time.After(5 * time.Second)
	for range n {
		select {
		case msg, ok := <-sub.Messages():
			be.True(t, ok)
			msg.Ack()
			msgs = append(msgs, msg)
		case <-deadline:
			t.Fatalf("timed out waiting for %d messages (got %d)", n, len(msgs))
		}
	}
	return msgs
}

func assertSilent(t *testing.T, sub *Subscriber, d time.Duration) {
	t.Helper()
	select {
	case msg := <-sub.Messages():
		t.Fatalf("received unexpected message: %s", string(msg.Data))
	case <-time.After(d):
	}
}

func TestEmitAndSubscribe(t *testing.T) {
	conn, slot := setupTest(t, "emitsub")
	sub, _ := runSubscriber(t, conn, slot, nil)

	emit(t, conn, "orders", `{"id":1}`)
	emit(t, conn, "orders", `{"id":2}`)

	msgs := collectMessages(t, sub, 2)
	be.Equal(t, string(msgs[0].Data), `{"id":1}`)
	be.Equal(t, string(msgs[1].Data), `{"id":2}`)
	be.Equal(t, msgs[0].Prefix, "orders")
	be.True(t, msgs[0].CommitLSN > 0)
	be.True(t, msgs[0].LSN > 0)
	be.True(t, msgs[1].CommitLSN > msgs[0].CommitLSN)
}

func TestTransactionRollback(t *testing.T) {
	conn, slot := setupTest(t, "rollback")
	sub, _ := runSubscriber(t, conn, slot, nil)

	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	be.Err(t, err, nil)
	be.Err(t, Emit(ctx, tx, "orders", json.RawMessage(`"rolled-back"`)), nil)
	be.Err(t, tx.Rollback(ctx), nil)

	emit(t, conn, "orders", `"committed"`)
	msgs := collectMessages(t, sub, 1)
	be.Equal(t, string(msgs[0].Data), `"committed"`)

	assertSilent(t, sub, 500*time.Millisecond)
}

func TestAllPrefixesDelivered(t *testing.T) {
	conn, slot := setupTest(t, "allprefix")
	sub, _ := runSubscriber(t, conn, slot, nil)

	emit(t, conn, "orders", `"order-data"`)
	emit(t, conn, "users", `"user-data"`)
	emit(t, conn, "inventory", `"inv-data"`)

	msgs := collectMessages(t, sub, 3)
	be.Equal(t, msgs[0].Prefix, "orders")
	be.Equal(t, string(msgs[0].Data), `"order-data"`)
	be.Equal(t, msgs[1].Prefix, "users")
	be.Equal(t, string(msgs[1].Data), `"user-data"`)
	be.Equal(t, msgs[2].Prefix, "inventory")
	be.Equal(t, string(msgs[2].Data), `"inv-data"`)
}

func TestMultipleMessagesInTransaction(t *testing.T) {
	conn, slot := setupTest(t, "multi")
	sub, _ := runSubscriber(t, conn, slot, nil)

	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	be.Err(t, err, nil)
	be.Err(t, Emit(ctx, tx, "orders", json.RawMessage(`"first"`)), nil)
	be.Err(t, Emit(ctx, tx, "orders", json.RawMessage(`"second"`)), nil)
	be.Err(t, tx.Commit(ctx), nil)

	msgs := collectMessages(t, sub, 2)
	be.Equal(t, string(msgs[0].Data), `"first"`)
	be.Equal(t, string(msgs[1].Data), `"second"`)
	be.Equal(t, msgs[0].CommitLSN, msgs[1].CommitLSN)
	be.True(t, msgs[1].LSN > msgs[0].LSN)
}

func TestMessageIDAscending(t *testing.T) {
	conn, slot := setupTest(t, "idorder")
	sub, _ := runSubscriber(t, conn, slot, nil)

	ctx := t.Context()

	// Mix of multi-message and single-message transactions exercises both
	// intra-transaction (LSN) and cross-transaction (CommitLSN) components
	// of the composite ID.
	be.Err(t, pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := Emit(ctx, tx, "orders", []byte(`"tx1-a"`)); err != nil {
			return err
		}
		return Emit(ctx, tx, "orders", []byte(`"tx1-b"`))
	}), nil)

	emit(t, conn, "orders", `"tx2"`)

	be.Err(t, pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := Emit(ctx, tx, "orders", []byte(`"tx3-a"`)); err != nil {
			return err
		}
		return Emit(ctx, tx, "orders", []byte(`"tx3-b"`))
	}), nil)

	msgs := collectMessages(t, sub, 5)

	for i := 1; i < len(msgs); i++ {
		be.True(t, msgs[i-1].ID() < msgs[i].ID())
	}
}

func TestStopAndRestart(t *testing.T) {
	conn, slot := setupTest(t, "restart")

	// Phase 1: start, deliver, stop. stop1() closes the replication conn so
	// phase 2 can reconnect to the same slot.
	sub1, stop1 := runSubscriber(t, conn, slot, &Options{StandbyTimeout: 200 * time.Millisecond})

	emit(t, conn, "orders", `"phase1"`)
	msgs := collectMessages(t, sub1, 1)
	be.Equal(t, string(msgs[0].Data), `"phase1"`)

	// Wait for confirmed_flush_lsn to catch up so phase 1 is not redelivered.
	waitForSlotAdvance(t, conn, slot, msgs[0].CommitLSN)

	stop1()

	emit(t, conn, "orders", `"phase2"`)

	// Phase 2: restart, verify only the new message.
	sub2, _ := runSubscriber(t, conn, slot, nil)
	msgs2 := collectMessages(t, sub2, 1)
	be.Equal(t, string(msgs2[0].Data), `"phase2"`)
	assertSilent(t, sub2, 500*time.Millisecond)
}

// TestAtLeastOnceDelivery receives a message but never acks it, so the slot's
// confirmed_flush_lsn never advances, then verifies a fresh subscriber
// redelivers the same message.
func TestAtLeastOnceDelivery(t *testing.T) {
	conn, slot := setupTest(t, "atleastonce")

	// Phase 1: receive but do NOT ack, then cancel. Without an ack the
	// subscriber never advances appliedLSN past 0, so every standby status
	// update reports 0/0 and the slot's confirmed_flush_lsn stays put. On
	// reconnect Postgres redelivers everything after confirmed_flush_lsn.
	sub1, stop1 := runSubscriber(t, conn, slot, nil)

	emit(t, conn, "orders", `"important"`)

	var msg Message
	select {
	case msg = <-sub1.Messages():
		be.Equal(t, string(msg.Data), `"important"`)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for message")
	}

	stop1()

	// Phase 2: restart — the same message should be redelivered.
	sub2, _ := runSubscriber(t, conn, slot, nil)

	msgs := collectMessages(t, sub2, 1)
	be.Equal(t, string(msgs[0].Data), `"important"`)
	be.Equal(t, msgs[0].CommitLSN, msg.CommitLSN)
	be.Equal(t, msgs[0].LSN, msg.LSN)
}

// TestEmitGenericStruct exercises Emit with a struct payload and asserts the
// wire format.
func TestEmitGenericStruct(t *testing.T) {
	conn, slot := setupTest(t, "generic")
	sub, _ := runSubscriber(t, conn, slot, nil)

	type orderEvent struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}

	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	be.Err(t, err, nil)
	payload, err := json.Marshal(orderEvent{ID: 42, Name: "widget"})
	be.Err(t, err, nil)
	be.Err(t, Emit(ctx, tx, "orders", payload), nil)
	be.Err(t, tx.Commit(ctx), nil)

	msgs := collectMessages(t, sub, 1)
	be.Equal(t, string(msgs[0].Data), `{"id":42,"name":"widget"}`)

	var got orderEvent
	be.Err(t, json.Unmarshal(msgs[0].Data, &got), nil)
	be.Equal(t, got.ID, 42)
	be.Equal(t, got.Name, "widget")
}

func TestStartCancelledContext(t *testing.T) {
	conn, slot := setupTest(t, "cancelctx")
	sub := NewSubscriber(newReplicationConn(t, conn), slot, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // cancel before Run
	err := sub.Run(ctx)
	be.True(t, err != nil)
}

func TestRunConcurrent(t *testing.T) {
	conn, slot := setupTest(t, "concurrent")
	rConn := newReplicationConn(t, conn)
	sub := NewSubscriber(rConn, slot, &Options{StandbyTimeout: 1 * time.Second})

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	const N = 5
	errs := make(chan error, N)
	var wg sync.WaitGroup
	for range N {
		wg.Go(func() { errs <- sub.Run(ctx) })
	}

	// Wait for the winning goroutine to actually start replicating.
	waitForSlot(t, conn, slot)
	cancel()
	wg.Wait()
	close(errs)
	_ = rConn.Close(context.Background())

	var canceled, alreadyStarted int
	for err := range errs {
		switch {
		case err == nil:
			t.Errorf("unexpected nil error from Run")
		case errors.Is(err, context.Canceled):
			canceled++
		case strings.Contains(err.Error(), "subscriber already started"):
			alreadyStarted++
		default:
			t.Errorf("unexpected error from Run: %v", err)
		}
	}
	be.Equal(t, canceled, 1)
	be.Equal(t, alreadyStarted, N-1)
}

func TestRunAfterFinish(t *testing.T) {
	conn, slot := setupTest(t, "afterfinish")
	rConn := newReplicationConn(t, conn)
	sub := NewSubscriber(rConn, slot, &Options{StandbyTimeout: 1 * time.Second})

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- sub.Run(ctx) }()

	waitForSlot(t, conn, slot)
	cancel()

	select {
	case err := <-errCh:
		be.Err(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("subscriber did not stop within 5s")
	}

	// Messages channel must be closed after Run returns.
	select {
	case _, ok := <-sub.Messages():
		be.True(t, !ok)
	case <-time.After(time.Second):
		t.Fatal("messages channel not closed after Run returned")
	}
	err := rConn.Close(context.Background())
	be.Err(t, err, nil)

	// A second Run on the same subscriber must error.
	err = sub.Run(t.Context())
	be.Err(t, err)
}

func TestDropSlot(t *testing.T) {
	conn, slot := setupTest(t, "drop")

	// Start and stop a subscriber so the slot gets created, then released.
	_, stop := runSubscriber(t, conn, slot, nil)
	stop()

	var exists bool
	err := conn.QueryRow(t.Context(),
		"SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", slot).Scan(&exists)
	be.Err(t, err, nil)
	be.True(t, exists)

	be.Err(t, DropSlot(t.Context(), newReplicationConn(t, conn), slot), nil)

	err = conn.QueryRow(t.Context(),
		"SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", slot).Scan(&exists)
	be.Err(t, err, nil)
	be.True(t, !exists)
}
