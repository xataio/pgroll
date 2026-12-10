// SPDX-License-Identifier: Apache-2.0

package sessionconn

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
)

// Statement describes a session initialization query executed on each newly
// opened database connection.
type Statement struct {
	Description string
	SQL         string
}

// connector wraps a driver.Connector to run initialization statements whenever
// database/sql opens a new physical connection. It intentionally omits io.Closer
// so closing a *sql.DB does not close a caller-owned connector.
type connector struct {
	base  driver.Connector
	stmts []Statement
}

// New returns a driver.Connector that runs stmts on every new connection
// returned by base.
func New(base driver.Connector, stmts ...Statement) driver.Connector {
	copied := make([]Statement, len(stmts))
	copy(copied, stmts)
	return &connector{
		base:  base,
		stmts: copied,
	}
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}

	for _, stmt := range c.stmts {
		if err := execStmt(ctx, conn, stmt.SQL); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("unable to %s: %w", stmt.Description, err)
		}
	}

	return conn, nil
}

func (c *connector) Driver() driver.Driver {
	return c.base.Driver()
}

func execStmt(ctx context.Context, conn driver.Conn, query string) error {
	if execer, ok := conn.(driver.ExecerContext); ok {
		_, err := execer.ExecContext(ctx, query, nil)
		if !errors.Is(err, driver.ErrSkip) {
			return err
		}
	}

	preparer, ok := conn.(driver.ConnPrepareContext)
	if !ok {
		return errors.New("connection does not implement driver.ExecerContext or driver.ConnPrepareContext")
	}

	stmt, err := preparer.PrepareContext(ctx, query)
	if err != nil {
		return err
	}

	stmtExecer, ok := stmt.(driver.StmtExecContext)
	if !ok {
		_ = stmt.Close()
		return errors.New("prepared statement does not implement driver.StmtExecContext")
	}

	_, execErr := stmtExecer.ExecContext(ctx, nil)
	closeErr := stmt.Close()
	if execErr != nil {
		return execErr
	}
	return closeErr
}
