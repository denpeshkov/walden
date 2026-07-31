package walden

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Emit emits a logical decoding message in the transaction.
// The message becomes visible to subscribers only when the transaction commits.
func Emit(ctx context.Context, tx pgx.Tx, prefix string, data []byte) error {
	if _, err := tx.Exec(ctx, "select pg_logical_emit_message(true, $1, $2)", prefix, data); err != nil {
		return fmt.Errorf("emit message: %w", err)
	}
	return nil
}
