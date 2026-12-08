package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGatewayProfitRawCostBaseMigration(t *testing.T) {
	content, err := FS.ReadFile("412_gateway_profit_raw_cost_base.sql")
	require.NoError(t, err)

	sql := strings.Join(strings.Fields(string(content)), " ")
	require.Contains(t, sql, "CREATE OR REPLACE VIEW account_profit_events")
	require.Contains(t, sql,
		"WHEN u.procurement_cost_snapshot->>'version'='1' AND jsonb_typeof(u.procurement_cost_snapshot->'total_cost')='number' THEN (u.procurement_cost_snapshot->>'total_cost')::numeric")
	require.Contains(t, sql, "ELSE COALESCE(usage_free_tier_quote(u.customer_cost_details,u.rate_multiplier),u.total_cost) END AS standard")
	require.Contains(t, sql, "CREATE OR REPLACE VIEW account_usage_financial_events")
	require.Contains(t, sql, "jsonb_typeof(procurement_cost_snapshot->'total_cost')='number'")
}
