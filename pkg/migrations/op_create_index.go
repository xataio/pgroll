// SPDX-License-Identifier: Apache-2.0

package migrations

import (
	"context"
	"fmt"

	"github.com/lib/pq"
	pgq "github.com/xataio/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/xataio/pgroll/pkg/db"
	"github.com/xataio/pgroll/pkg/schema"
)

var (
	_ Operation  = (*OpCreateIndex)(nil)
	_ Createable = (*OpCreateIndex)(nil)
)

func (o *OpCreateIndex) Start(ctx context.Context, l Logger, conn db.DB, s *schema.Schema) (*StartResult, error) {
	l.LogOperationStart(o)

	table := s.GetTable(o.Table)
	if table == nil {
		return nil, TableDoesNotExistError{Name: o.Table}
	}

	cols := make([]IndexField, 0, len(o.Columns))
	for _, settings := range o.Columns {
		physicalName := table.PhysicalColumnNamesFor(settings.Column)
		settings.Column = physicalName[0]
		cols = append(cols, settings)
	}

	predicate, err := resolveIndexPredicate(o.Predicate, table)
	if err != nil {
		return nil, fmt.Errorf("resolve index predicate: %w", err)
	}

	dbActions := []DBAction{
		NewCreateIndexConcurrentlyAction(
			conn,
			table.Name,
			o.Name,
			string(o.Method),
			o.Unique,
			cols,
			o.StorageParameters,
			predicate,
		),
	}

	return &StartResult{Actions: dbActions}, nil
}

func resolveIndexPredicate(predicate string, table *schema.Table) (string, error) {
	if predicate == "" {
		return predicate, nil
	}

	physicalNames := make(map[string]string)
	for virtualName, column := range table.Columns {
		if !column.Deleted && virtualName != column.Name {
			physicalNames[virtualName] = column.Name
		}
	}
	if len(physicalNames) == 0 {
		return predicate, nil
	}

	parsed, err := pgq.Parse("CREATE INDEX ON t (c) WHERE " + predicate)
	if err != nil {
		return "", err
	}
	if len(parsed.Stmts) != 1 {
		return "", fmt.Errorf("expected a single index predicate")
	}
	expression := parsed.Stmts[0].GetStmt().GetIndexStmt().GetWhereClause()
	changed := false
	err = protorange.Range(expression.ProtoReflect(), func(path protopath.Values) error {
		message, ok := path.Index(-1).Value.Interface().(protoreflect.Message)
		if !ok {
			return nil
		}
		reference, ok := message.Interface().(*pgq.ColumnRef)
		if !ok || len(reference.Fields) == 0 {
			return nil
		}
		// Resolve column names while preserving qualifiers and any matching literals.
		name := reference.Fields[len(reference.Fields)-1].GetString_()
		if physicalName, ok := physicalNames[name.GetSval()]; ok {
			name.Sval = physicalName
			changed = true
		}
		return protorange.Break
	})
	if err != nil {
		return "", err
	}
	if !changed {
		return predicate, nil
	}
	return pgq.DeparseExpr(expression)
}

func (o *OpCreateIndex) Complete(l Logger, conn db.DB, s *schema.Schema) ([]DBAction, error) {
	l.LogOperationComplete(o)

	// No-op
	return nil, nil
}

func (o *OpCreateIndex) Rollback(l Logger, conn db.DB, s *schema.Schema) ([]DBAction, error) {
	l.LogOperationRollback(o)

	// drop the index concurrently
	return []DBAction{NewDropIndexAction(conn, o.Name)}, nil
}

func (o *OpCreateIndex) Validate(ctx context.Context, s *schema.Schema) error {
	if o.Name == "" {
		return FieldRequiredError{Name: "name"}
	}

	if err := ValidateIdentifierLength(o.Name); err != nil {
		return err
	}

	table := s.GetTable(o.Table)
	if table == nil {
		return TableDoesNotExistError{Name: o.Table}
	}

	for _, field := range o.Columns {
		if field.Column == "" {
			return FieldRequiredError{Name: "column"}
		}
		if table.GetColumn(field.Column) == nil {
			return ColumnDoesNotExistError{Table: o.Table, Name: field.Column}
		}
	}

	// Index names must be unique across the entire schema.
	for _, table := range s.Tables {
		_, ok := table.Indexes[o.Name]
		if ok {
			return IndexAlreadyExistsError{Name: o.Name}
		}
	}

	return nil
}

func quoteColumnNames(columns []string) (quoted []string) {
	for _, col := range columns {
		quoted = append(quoted, pq.QuoteIdentifier(col))
	}
	return quoted
}

// ParseCreateIndexMethod parsed index methods into OpCreateIndexMethod
func ParseCreateIndexMethod(method string) (OpCreateIndexMethod, error) {
	switch method {
	case "btree":
		return OpCreateIndexMethodBtree, nil
	case "hash":
		return OpCreateIndexMethodHash, nil
	case "gist":
		return OpCreateIndexMethodGist, nil
	case "spgist":
		return OpCreateIndexMethodSpgist, nil
	case "gin":
		return OpCreateIndexMethodGin, nil
	case "brin":
		return OpCreateIndexMethodBrin, nil
	default:
		return OpCreateIndexMethodBtree, fmt.Errorf("unknown method: %s", method)
	}
}
