// SPDX-License-Identifier: Apache-2.0

package sessionconn_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/xataio/pgroll/internal/sessionconn"
)

type recordedConn struct {
	execErrOn  string
	usePrepare bool
	skipExec   bool

	mu          sync.Mutex
	executed    []string
	prepared    []string
	stmtClosed  bool
	connClosed  bool
	connectCall int
}

func (c *recordedConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected non-context Prepare")
}

func (c *recordedConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connClosed = true
	return nil
}

func (c *recordedConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected Begin")
}

type execerConn struct {
	*recordedConn
}

func (c *execerConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if c.skipExec {
		return nil, driver.ErrSkip
	}
	c.mu.Lock()
	c.executed = append(c.executed, query)
	c.mu.Unlock()
	if c.execErrOn != "" && query == c.execErrOn {
		return nil, errors.New("boom")
	}
	return driver.RowsAffected(0), nil
}

func (c *execerConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	c.mu.Lock()
	c.prepared = append(c.prepared, query)
	c.mu.Unlock()
	return &preparedStmt{parent: c.recordedConn, query: query}, nil
}

func (c *execerConn) Ping(context.Context) error {
	return nil
}

type prepareOnlyConn struct {
	*recordedConn
}

func (c *prepareOnlyConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	c.mu.Lock()
	c.prepared = append(c.prepared, query)
	c.mu.Unlock()
	return &preparedStmt{parent: c.recordedConn, query: query}, nil
}

func (c *prepareOnlyConn) Ping(context.Context) error {
	return nil
}

type preparedStmt struct {
	parent *recordedConn
	query  string
}

func (s *preparedStmt) Close() error {
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	s.parent.stmtClosed = true
	return nil
}

func (s *preparedStmt) NumInput() int { return 0 }
func (s *preparedStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("unexpected non-context Exec")
}

func (s *preparedStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (s *preparedStmt) ExecContext(_ context.Context, _ []driver.NamedValue) (driver.Result, error) {
	s.parent.mu.Lock()
	s.parent.executed = append(s.parent.executed, s.query)
	s.parent.mu.Unlock()
	if s.parent.execErrOn != "" && s.query == s.parent.execErrOn {
		return nil, errors.New("prepare boom")
	}
	return driver.RowsAffected(0), nil
}

type spyBaseConnector struct {
	mu      sync.Mutex
	conns   []*recordedConn
	closed  bool
	nextCfg func(*recordedConn)
}

func (s *spyBaseConnector) Connect(context.Context) (driver.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rc := &recordedConn{connectCall: len(s.conns) + 1}
	if s.nextCfg != nil {
		s.nextCfg(rc)
	}
	s.conns = append(s.conns, rc)
	if rc.usePrepare {
		return &prepareOnlyConn{recordedConn: rc}, nil
	}
	return &execerConn{recordedConn: rc}, nil
}

func (s *spyBaseConnector) Driver() driver.Driver {
	return nil
}

func (s *spyBaseConnector) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func TestConnectorRunsStatementsOnEveryConnectAndLeavesBaseOpenOnClose(t *testing.T) {
	base := &spyBaseConnector{}
	var _ io.Closer = base

	wrapped := sessionconn.New(
		base,
		sessionconn.Statement{Description: "set search_path", SQL: `SET search_path TO "public"`},
		sessionconn.Statement{Description: "set application_name", SQL: `SET application_name TO 'pgroll'`},
	)

	_, isCloser := wrapped.(io.Closer)
	require.False(t, isCloser, "wrapped connector must not implement io.Closer")

	db := sql.OpenDB(wrapped)
	c1, err := db.Conn(context.Background())
	require.NoError(t, err)
	c2, err := db.Conn(context.Background())
	require.NoError(t, err)
	require.NoError(t, c1.Close())
	require.NoError(t, c2.Close())
	require.NoError(t, db.Close())

	require.False(t, base.closed, "sql.DB.Close must not close caller-owned base connector")
	require.Len(t, base.conns, 2)
	for _, rc := range base.conns {
		require.Equal(t, []string{
			`SET search_path TO "public"`,
			`SET application_name TO 'pgroll'`,
		}, rc.executed)
		require.True(t, rc.connClosed)
	}
}

func TestConnectorPrepareFallbackAndErrSkip(t *testing.T) {
	t.Run("ErrSkip falls back to PrepareContext", func(t *testing.T) {
		base := &spyBaseConnector{
			nextCfg: func(rc *recordedConn) { rc.skipExec = true },
		}
		wrapped := sessionconn.New(base, sessionconn.Statement{Description: "set role", SQL: `SET ROLE "pgroll"`})
		conn, err := wrapped.Connect(context.Background())
		require.NoError(t, err)
		require.NoError(t, conn.Close())

		require.Len(t, base.conns, 1)
		require.Equal(t, []string{`SET ROLE "pgroll"`}, base.conns[0].prepared)
		require.Equal(t, []string{`SET ROLE "pgroll"`}, base.conns[0].executed)
		require.True(t, base.conns[0].stmtClosed)
	})

	t.Run("Conn without ExecerContext uses PrepareContext", func(t *testing.T) {
		base := &spyBaseConnector{
			nextCfg: func(rc *recordedConn) { rc.usePrepare = true },
		}
		wrapped := sessionconn.New(base, sessionconn.Statement{Description: "set lock_timeout", SQL: `SET lock_timeout TO '500ms'`})
		conn, err := wrapped.Connect(context.Background())
		require.NoError(t, err)
		require.NoError(t, conn.Close())

		require.Len(t, base.conns, 1)
		require.Equal(t, []string{`SET lock_timeout TO '500ms'`}, base.conns[0].prepared)
		require.Equal(t, []string{`SET lock_timeout TO '500ms'`}, base.conns[0].executed)
		require.True(t, base.conns[0].stmtClosed)
	})
}

func TestConnectorClosesConnOnInitError(t *testing.T) {
	base := &spyBaseConnector{
		nextCfg: func(rc *recordedConn) { rc.execErrOn = "SET broken" },
	}
	wrapped := sessionconn.New(
		base,
		sessionconn.Statement{Description: "set ok", SQL: "SET ok"},
		sessionconn.Statement{Description: "set broken", SQL: "SET broken"},
	)

	conn, err := wrapped.Connect(context.Background())
	require.Nil(t, conn)
	require.ErrorContains(t, err, "unable to set broken")
	require.Len(t, base.conns, 1)
	require.True(t, base.conns[0].connClosed)
}
