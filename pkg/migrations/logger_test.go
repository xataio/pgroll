// SPDX-License-Identifier: Apache-2.0

package migrations

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoggerInfoLogsKeyValuePairs(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := &migrationLogger{
		logger: *pterm.DefaultLogger.WithFormatter(pterm.LogFormatterJSON).WithWriter(&buf),
	}

	logger.Info("creating baseline", "version", "01_initial_schema", "schema", "public")

	var got map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &got))
	delete(got, "timestamp")

	assert.Equal(t, map[string]any{
		"level":   "INFO",
		"msg":     "creating baseline",
		"version": "01_initial_schema",
		"schema":  "public",
	}, got)
}
