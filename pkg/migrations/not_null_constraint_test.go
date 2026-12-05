// SPDX-License-Identifier: Apache-2.0

package migrations

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/xataio/pgroll/pkg/schema"
)

// execRecordingDB is a db.DB that records the statements passed to
// ExecContext.
type execRecordingDB struct {
	stmts []string
}

func (db *execRecordingDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	db.stmts = append(db.stmts, query)
	return nil, nil
}

func (db *execRecordingDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return nil, nil
}

func (db *execRecordingDB) WithRetryableTransaction(ctx context.Context, f func(context.Context, *sql.Tx) error) error {
	return nil
}

func (db *execRecordingDB) Close() error { return nil }

// notNullCheckStmts executes the CreateCheckConstraintActions in actions
// against a recording connection and returns the generated SQL.
func notNullCheckStmts(t *testing.T, conn *execRecordingDB, actions []DBAction) []string {
	t.Helper()
	for _, a := range actions {
		if cc, ok := a.(*CreateCheckConstraintAction); ok {
			require.NoError(t, cc.Execute(context.Background()))
		}
	}
	return conn.stmts
}

func notNullTestSchema(column string) *schema.Schema {
	return &schema.Schema{
		Name: "public",
		Tables: map[string]*schema.Table{
			"users": {
				Name: "users",
				Columns: map[string]*schema.Column{
					column: {Name: column, Type: "text", Nullable: true},
				},
			},
		},
	}
}

func TestNotNullConstraintQuotesColumnName(t *testing.T) {
	testCases := map[string]struct {
		column       string
		expectedStmt string
	}{
		"lowercase column name": {
			column:       "name",
			expectedStmt: `ALTER TABLE "users" ADD CONSTRAINT "_pgroll_check_not_null_name" CHECK ("_pgroll_new_name" IS NOT NULL) NOT VALID`,
		},
		"mixed-case column name": {
			column:       "FullName",
			expectedStmt: `ALTER TABLE "users" ADD CONSTRAINT "_pgroll_check_not_null_FullName" CHECK ("_pgroll_new_FullName" IS NOT NULL) NOT VALID`,
		},
		"column name containing a space": {
			column:       "full name",
			expectedStmt: `ALTER TABLE "users" ADD CONSTRAINT "_pgroll_check_not_null_full name" CHECK ("_pgroll_new_full name" IS NOT NULL) NOT VALID`,
		},
	}

	for name, tc := range testCases {
		t.Run("add_column/"+name, func(t *testing.T) {
			conn := &execRecordingDB{}
			op := &OpAddColumn{
				Table:  "users",
				Column: Column{Name: tc.column, Type: "text", Nullable: false},
				Up:     "'x'",
			}
			res, err := op.Start(context.Background(), NewNoopLogger(), conn, notNullTestSchema("id"))
			require.NoError(t, err)

			stmts := notNullCheckStmts(t, conn, res.Actions)
			require.Len(t, stmts, 1)
			require.Equal(t, tc.expectedStmt, stmts[0])
		})

		t.Run("set_not_null/"+name, func(t *testing.T) {
			conn := &execRecordingDB{}
			op := &OpSetNotNull{
				Table:  "users",
				Column: tc.column,
				Up:     tc.column,
			}
			res, err := op.Start(context.Background(), NewNoopLogger(), conn, notNullTestSchema(tc.column))
			require.NoError(t, err)

			stmts := notNullCheckStmts(t, conn, res.Actions)
			require.Len(t, stmts, 1)
			require.Equal(t, tc.expectedStmt, stmts[0])
		})
	}
}
