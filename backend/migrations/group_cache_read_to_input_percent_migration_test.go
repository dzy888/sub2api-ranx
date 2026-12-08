package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGroupCacheReadToInputPercentMigration(t *testing.T) {
	content, err := FS.ReadFile("411_group_cache_read_to_input_percent.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql,
		"ADD COLUMN IF NOT EXISTS cache_read_to_input_percent DECIMAL(10, 4) NOT NULL DEFAULT 0")
	require.Contains(t, sql, "COMMENT ON COLUMN groups.cache_read_to_input_percent")
}
