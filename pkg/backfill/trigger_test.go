// SPDX-License-Identifier: Apache-2.0

package backfill

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/xataio/pgroll/pkg/schema"
)

func TestBuildFunction(t *testing.T) {
	testCases := []struct {
		name     string
		config   triggerConfig
		expected string
	}{
		{
			name: "simple up trigger",
			config: triggerConfig{
				Name:      "triggerName",
				Direction: TriggerDirectionUp,
				Columns: map[string]*schema.Column{
					"id":       {Name: "id", Type: "int"},
					"username": {Name: "username", Type: "text"},
					"product":  {Name: "product", Type: "text"},
					"review":   {Name: "review", Type: "text"},
				},
				SchemaName:          "public",
				LatestSchema:        "public_01_migration_name",
				TableName:           "reviews",
				PhysicalColumn:      "_pgroll_new_review",
				NeedsBackfillColumn: CNeedsBackfillColumn,
				SQL:                 []string{"product || 'is good'"},
			},
			expected: `CREATE OR REPLACE FUNCTION "triggerName"()
    RETURNS TRIGGER
    LANGUAGE PLPGSQL
    AS $$
    DECLARE
      "id" "public"."reviews"."id"%TYPE := NEW."id";
      "product" "public"."reviews"."product"%TYPE := NEW."product";
      "review" "public"."reviews"."review"%TYPE := NEW."review";
      "username" "public"."reviews"."username"%TYPE := NEW."username";
      latest_schema text;
      search_path text;
    BEGIN
      SELECT current_setting
        INTO search_path
        FROM current_setting('search_path');

      IF search_path != 'public_01_migration_name' THEN
        NEW."_pgroll_new_review" = product || 'is good';
        NEW."_pgroll_needs_backfill" = false;
      END IF;

      RETURN NEW;
    END; $$
`,
		},
		{
			name: "multiple up trigger",
			config: triggerConfig{
				Name:      "triggerName",
				Direction: TriggerDirectionUp,
				Columns: map[string]*schema.Column{
					"id":       {Name: "id", Type: "int"},
					"username": {Name: "username", Type: "text"},
					"product":  {Name: "product", Type: "text"},
					"review":   {Name: "review", Type: "text"},
				},
				SchemaName:          "public",
				LatestSchema:        "public_01_migration_name",
				TableName:           "reviews",
				PhysicalColumn:      "_pgroll_new_review",
				NeedsBackfillColumn: CNeedsBackfillColumn,
				SQL: []string{
					"product || 'is good'",
					"CASE WHEN NEW.\"_pgroll_new_review\" = 'bad' THEN 'bad review' ELSE 'good review' END",
				},
			},
			expected: `CREATE OR REPLACE FUNCTION "triggerName"()
    RETURNS TRIGGER
    LANGUAGE PLPGSQL
    AS $$
    DECLARE
      "id" "public"."reviews"."id"%TYPE := NEW."id";
      "product" "public"."reviews"."product"%TYPE := NEW."product";
      "review" "public"."reviews"."review"%TYPE := NEW."review";
      "username" "public"."reviews"."username"%TYPE := NEW."username";
      latest_schema text;
      search_path text;
    BEGIN
      SELECT current_setting
        INTO search_path
        FROM current_setting('search_path');

      IF search_path != 'public_01_migration_name' THEN
        NEW."_pgroll_new_review" = product || 'is good';
        NEW."_pgroll_new_review" = CASE WHEN NEW."_pgroll_new_review" = 'bad' THEN 'bad review' ELSE 'good review' END;
        NEW."_pgroll_needs_backfill" = false;
      END IF;

      RETURN NEW;
    END; $$
`,
		},
		{
			name: "simple down trigger",
			config: triggerConfig{
				Name:      "triggerName",
				Direction: TriggerDirectionDown,
				Columns: map[string]*schema.Column{
					"id":       {Name: "id", Type: "int"},
					"username": {Name: "username", Type: "text"},
					"product":  {Name: "product", Type: "text"},
					"review":   {Name: "review", Type: "text"},
				},
				SchemaName:          "public",
				LatestSchema:        "public_01_migration_name",
				TableName:           "reviews",
				PhysicalColumn:      "review",
				NeedsBackfillColumn: CNeedsBackfillColumn,
				SQL:                 []string{`NEW."_pgroll_new_review"`},
			},
			expected: `CREATE OR REPLACE FUNCTION "triggerName"()
    RETURNS TRIGGER
    LANGUAGE PLPGSQL
    AS $$
    DECLARE
      "id" "public"."reviews"."id"%TYPE := NEW."id";
      "product" "public"."reviews"."product"%TYPE := NEW."product";
      "review" "public"."reviews"."review"%TYPE := NEW."review";
      "username" "public"."reviews"."username"%TYPE := NEW."username";
      latest_schema text;
      search_path text;
    BEGIN
      SELECT current_setting
        INTO search_path
        FROM current_setting('search_path');

      IF search_path = 'public_01_migration_name' THEN
        NEW."review" = NEW."_pgroll_new_review";
        NEW."_pgroll_needs_backfill" = false;
      END IF;

      RETURN NEW;
    END; $$
`,
		},
		{
			name: "down trigger with aliased column",
			config: triggerConfig{
				Name:      "triggerName",
				Direction: TriggerDirectionDown,
				Columns: map[string]*schema.Column{
					"id":       {Name: "id", Type: "int"},
					"username": {Name: "username", Type: "text"},
					"product":  {Name: "product", Type: "text"},
					"review":   {Name: "review", Type: "text"},
					"rating":   {Name: "_pgroll_new_rating", Type: "integer"},
				},
				SchemaName:          "public",
				LatestSchema:        "public_01_migration_name",
				TableName:           "reviews",
				PhysicalColumn:      "rating",
				NeedsBackfillColumn: CNeedsBackfillColumn,
				SQL:                 []string{`CAST(rating as text)`},
			},
			expected: `CREATE OR REPLACE FUNCTION "triggerName"()
    RETURNS TRIGGER
    LANGUAGE PLPGSQL
    AS $$
    DECLARE
      "id" "public"."reviews"."id"%TYPE := NEW."id";
      "product" "public"."reviews"."product"%TYPE := NEW."product";
      "rating" "public"."reviews"."_pgroll_new_rating"%TYPE := NEW."_pgroll_new_rating";
      "review" "public"."reviews"."review"%TYPE := NEW."review";
      "username" "public"."reviews"."username"%TYPE := NEW."username";
      latest_schema text;
      search_path text;
    BEGIN
      SELECT current_setting
        INTO search_path
        FROM current_setting('search_path');

      IF search_path = 'public_01_migration_name' THEN
        NEW."rating" = CAST(rating as text);
        NEW."_pgroll_needs_backfill" = false;
      END IF;

      RETURN NEW;
    END; $$
`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sql, err := buildFunction(tc.config)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, sql)
		})
	}
}

func TestBuildTrigger(t *testing.T) {
	testCases := []struct {
		name     string
		config   triggerConfig
		expected string
	}{
		{
			name: "trigger",
			config: triggerConfig{
				Name:      "triggerName",
				TableName: "reviews",
			},
			expected: `CREATE OR REPLACE TRIGGER "triggerName"
    BEFORE UPDATE OR INSERT
    ON "reviews"
    FOR EACH ROW
    EXECUTE PROCEDURE "triggerName"();
`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sql, err := buildTrigger(tc.config)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, sql)
		})
	}
}

func TestRewriteTriggerSQL(t *testing.T) {
	testCases := []struct {
		name     string
		column   string
		sql      string
		expected string
	}{
		{
			name:     "column references",
			column:   "plan",
			sql:      `(plan || '-' || plan)`,
			expected: `(NEW."_pgroll_new_plan" || '-' || NEW."_pgroll_new_plan")`,
		},
		{
			name:     "string literal",
			column:   "plan",
			sql:      `COALESCE(plan, 'legacy plan')`,
			expected: `COALESCE(NEW."_pgroll_new_plan", 'legacy plan')`,
		},
		{
			name:     "string literal with an escaped quote",
			column:   "plan",
			sql:      `'it''s a plan' || plan`,
			expected: `'it''s a plan' || NEW."_pgroll_new_plan"`,
		},
		{
			name:     "escape string literal",
			column:   "plan",
			sql:      `E'it\'s a plan' || plan`,
			expected: `E'it\'s a plan' || NEW."_pgroll_new_plan"`,
		},
		{
			name:     "dollar quoted string literal",
			column:   "plan",
			sql:      `$q$it's a plan$q$ || plan`,
			expected: `$q$it's a plan$q$ || NEW."_pgroll_new_plan"`,
		},
		{
			name:     "comments",
			column:   "plan",
			sql:      "/* old plan */ plan -- new plan\n",
			expected: "/* old plan */ NEW.\"_pgroll_new_plan\" -- new plan\n",
		},
		{
			name:     "quoted column name",
			column:   "plan",
			sql:      `"plan" || 'plan'`,
			expected: `NEW."_pgroll_new_plan" || 'plan'`,
		},
		{
			name:     "quoted column name with a Unicode prefix",
			column:   "plan",
			sql:      `U&"plan" || U&'plan'`,
			expected: `NEW."_pgroll_new_plan" || U&'plan'`,
		},
		{
			name:     "mixed case column name",
			column:   "userPlan",
			sql:      `"userPlan" || 'userPlan'`,
			expected: `NEW."_pgroll_new_userPlan" || 'userPlan'`,
		},
		{
			name:     "column name that contains a quote",
			column:   `my"plan`,
			sql:      `"my""plan" || 'plan'`,
			expected: `NEW."_pgroll_new_my""plan" || 'plan'`,
		},
		{
			name:     "longer names that contain the column name",
			column:   "plan",
			sql:      `plan || old_plan || "plan b" || plans`,
			expected: `NEW."_pgroll_new_plan" || old_plan || "plan b" || plans`,
		},
		{
			name:     "function with the name of the column",
			column:   "lower",
			sql:      `lower(lower)`,
			expected: `lower(NEW."_pgroll_new_lower")`,
		},
		{
			name:     "type with the name of the column",
			column:   "text",
			sql:      `CAST(text AS text) || text::text`,
			expected: `CAST(NEW."_pgroll_new_text" AS text) || NEW."_pgroll_new_text"::text`,
		},
		{
			name:     "multi-byte characters before the column name",
			column:   "plan",
			sql:      `'größer plan ✓' || plan`,
			expected: `'größer plan ✓' || NEW."_pgroll_new_plan"`,
		},
		{
			name:     "invalid SQL",
			column:   "plan",
			sql:      `plan || 'legacy`,
			expected: `plan || 'legacy`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sql := rewriteTriggerSQL(tc.sql, tc.column, "_pgroll_new_"+tc.column)
			assert.Equal(t, tc.expected, sql)
		})
	}
}
