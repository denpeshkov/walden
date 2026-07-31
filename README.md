# walden

A small Go library for delivering **PostgreSQL logical decoding messages**.
May be used for implementing fast Transactional Outbox Pattern. See [this blog post](https://www.decodable.co/blog/the-wonders-of-postgres-logical-decoding-messages-for-cdc) for details.

Producers emit messages inside a transaction with [`pg_logical_emit_message`](https://www.postgresql.org/docs/current/functions-admin.html#FUNCTIONS-ADMIN-DBOBJECT).
Consumers stream them from a logical replication slot.

## Usage

### Emit

Call `Emit` inside any `pgx.Tx`. The message is published atomically with the transaction:

```go
err := walden.Emit(ctx, tx, "orders", []byte(`{"id":42}`))
```

### Subscribe

Open a connection with the `replication=database` runtime parameter, then run a `Subscriber`.
It creates the replication slot on first run (reusing an existing one), streams messages, and closes the channel when `Run` returns.

```go
sub := walden.NewSubscriber(conn, "orders", nil)

go func() { _ = sub.Run(ctx) }()

for msg := range sub.Messages() {
    // process msg.Prefix / msg.Data ...
    msg.Ack() // advances the slot; delivery blocks until Ack is called
}
```

Each `Message` has `Prefix`, `Data`, and its WAL position.
Messages are delivered in ascending `Message.ID()` order, one at a time.
The subscriber waits for `Ack` before advancing, so unacknowledged messages are redelivered after a reconnect.
