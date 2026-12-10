// SPDX-License-Identifier: Apache-2.0

package roll_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/xataio/pgroll/internal/testutils"
	"github.com/xataio/pgroll/pkg/backfill"
	"github.com/xataio/pgroll/pkg/db"
	"github.com/xataio/pgroll/pkg/migrations"
	"github.com/xataio/pgroll/pkg/roll"
	"github.com/xataio/pgroll/pkg/state"
)

type spyRollConnector struct {
	inner  driver.Connector
	mu     sync.Mutex
	calls  int
	closed bool
}

func (s *spyRollConnector) Connect(ctx context.Context) (driver.Conn, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return s.inner.Connect(ctx)
}

func (s *spyRollConnector) Driver() driver.Driver {
	return s.inner.Driver()
}

func (s *spyRollConnector) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func TestWithConnector(t *testing.T) {
	t.Parallel()

	testutils.WithConnectionToContainer(t, func(adminDB *sql.DB, connStr string) {
		ctx := context.Background()

		_, err := adminDB.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS app")
		require.NoError(t, err)
		_, err = adminDB.ExecContext(ctx, "GRANT ALL PRIVILEGES ON SCHEMA app TO pgroll")
		require.NoError(t, err)
		_, err = adminDB.ExecContext(ctx, "GRANT pgroll TO CURRENT_USER")
		require.NoError(t, err)

		innerState, err := pq.NewConnector(connStr)
		require.NoError(t, err)
		stateSpy := &spyRollConnector{inner: innerState}

		st, err := state.New(ctx, "", "pgroll", state.WithConnector(stateSpy))
		require.NoError(t, err)
		require.NoError(t, st.Init(ctx))

		innerRoll, err := pq.NewConnector(connStr)
		require.NoError(t, err)
		rollSpy := &spyRollConnector{inner: innerRoll}

		mig, err := roll.New(
			ctx,
			"",
			"app",
			st,
			roll.WithConnector(rollSpy),
			roll.WithLockTimeoutMs(500),
			roll.WithSearchPath("public"),
			roll.WithRole("pgroll"),
			roll.WithVersionSchema(false),
		)
		require.NoError(t, err)

		// Exercise two concurrent physical connections from Roll's *sql.DB pool
		// to verify session setup runs on every pooled connection.
		rdb, ok := mig.PgConn().(*db.RDB)
		require.True(t, ok)

		c1, err := rdb.DB.Conn(ctx)
		require.NoError(t, err)
		c2, err := rdb.DB.Conn(ctx)
		require.NoError(t, err)

		for _, c := range []*sql.Conn{c1, c2} {
			var searchPath, appName, noInferred, lockTimeout, role string
			require.NoError(t, c.QueryRowContext(ctx, "SHOW search_path").Scan(&searchPath))
			require.NoError(t, c.QueryRowContext(ctx, "SHOW application_name").Scan(&appName))
			require.NoError(t, c.QueryRowContext(ctx, "SHOW pgroll.no_inferred_migrations").Scan(&noInferred))
			require.NoError(t, c.QueryRowContext(ctx, "SHOW lock_timeout").Scan(&lockTimeout))
			require.NoError(t, c.QueryRowContext(ctx, "SELECT current_user").Scan(&role))

			require.Equal(t, "app, public", searchPath)
			require.Equal(t, "pgroll", appName)
			require.Equal(t, "TRUE", noInferred)
			require.Equal(t, "500ms", lockTimeout)
			require.Equal(t, "pgroll", role)
		}
		require.NoError(t, c1.Close())
		require.NoError(t, c2.Close())

		m := &migrations.Migration{
			Name:       "01_create_items",
			Operations: migrations.Operations{createTableOp("items")},
		}
		require.NoError(t, mig.Start(ctx, m, backfill.NewConfig()))
		require.NoError(t, mig.Complete(ctx))

		var exists bool
		err = adminDB.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_catalog.pg_tables
				WHERE schemaname = 'app' AND tablename = 'items' AND tableowner = 'pgroll'
			)`).Scan(&exists)
		require.NoError(t, err)
		require.True(t, exists)

		require.NoError(t, mig.Close())
		require.False(t, stateSpy.closed, "Roll.Close -> State.Close must not close caller-owned connector")
		require.False(t, rollSpy.closed, "Roll.Close must not close caller-owned connector")
		require.GreaterOrEqual(t, rollSpy.calls, 2)
	})
}

func TestWithConnectorNilFallsBackToURL(t *testing.T) {
	t.Parallel()

	testutils.WithConnectionToContainer(t, func(_ *sql.DB, connStr string) {
		ctx := context.Background()

		st, err := state.New(ctx, connStr, "pgroll", state.WithConnector(nil))
		require.NoError(t, err)
		require.NoError(t, st.Init(ctx))

		mig, err := roll.New(ctx, connStr, "public", st, roll.WithConnector(nil))
		require.NoError(t, err)
		require.NoError(t, mig.Close())
	})
}
