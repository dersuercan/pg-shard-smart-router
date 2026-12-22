package parser

import "testing"

func TestAnalyze(t *testing.T) {
	a := NewAnalyzer("tenant_id", "app.tenant_id")

	tests := []struct {
		name         string
		sql          string
		wantKind     StmtKind
		wantHint     RouteHint
		wantKey      string
		wantParamIdx int
		wantTenant   string
	}{
		{
			name:     "select with int shard key",
			sql:      "SELECT * FROM events WHERE tenant_id = 42 AND status = 'ok'",
			wantKind: StmtRead,
			wantKey:  "42",
		},
		{
			name:     "select with qualified string shard key and cast",
			sql:      "SELECT id FROM events e WHERE e.tenant_id = 'acme'::text",
			wantKind: StmtRead,
			wantKey:  "acme",
		},
		{
			name:         "select with bind placeholder",
			sql:          "SELECT * FROM events WHERE status = $1 AND tenant_id = $2::bigint",
			wantKind:     StmtRead,
			wantParamIdx: 2,
		},
		{
			name:     "select for update routes to primary",
			sql:      "SELECT * FROM events WHERE tenant_id = 't1' FOR UPDATE",
			wantKind: StmtWrite,
			wantKey:  "t1",
		},
		{
			name:     "select without shard key on OR",
			sql:      "SELECT * FROM events WHERE tenant_id = 1 OR tenant_id = 2",
			wantKind: StmtRead,
			wantKey:  "",
		},
		{
			name:     "insert literal",
			sql:      "INSERT INTO events (id, tenant_id, payload) VALUES (1, 'tenant-9', '{}')",
			wantKind: StmtWrite,
			wantKey:  "tenant-9",
		},
		{
			name:         "insert placeholder",
			sql:          "INSERT INTO events (tenant_id, payload) VALUES ($1, $2)",
			wantKind:     StmtWrite,
			wantParamIdx: 1,
		},
		{
			name:     "update with where shard key",
			sql:      "UPDATE events SET payload = '{}' WHERE tenant_id = 't7' AND id = 10",
			wantKind: StmtWrite,
			wantKey:  "t7",
		},
		{
			name:     "delete with where shard key",
			sql:      "DELETE FROM events WHERE tenant_id = 99",
			wantKind: StmtWrite,
			wantKey:  "99",
		},
		{
			name:     "begin transaction",
			sql:      "BEGIN",
			wantKind: StmtTxBegin,
		},
		{
			name:     "commit transaction",
			sql:      "COMMIT",
			wantKind: StmtTxCommit,
		},
		{
			name:     "rollback transaction",
			sql:      "ROLLBACK",
			wantKind: StmtTxRollback,
		},
		{
			name:       "set tenant session context",
			sql:        "SET app.tenant_id = 'acme'",
			wantKind:   StmtSetTenant,
			wantTenant: "acme",
		},
		{
			name:     "reset tenant session context",
			sql:      "RESET app.tenant_id",
			wantKind: StmtResetTenant,
		},
		{
			name:     "system query select 1",
			sql:      "SELECT 1",
			wantKind: StmtSystem,
		},
		{
			name:     "system query show",
			sql:      "SHOW server_version",
			wantKind: StmtSystem,
		},
		{
			name:     "select with primary route hint",
			sql:      "/*+ route:primary */ SELECT * FROM events WHERE tenant_id = 'acme'",
			wantKind: StmtRead,
			wantHint: HintPrimary,
			wantKey:  "acme",
		},
		{
			name:     "select with replica route hint",
			sql:      "SELECT /*+ ROUTE:REPLICA */ * FROM events WHERE tenant_id = 7",
			wantKind: StmtRead,
			wantHint: HintReplica,
			wantKey:  "7",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := a.Analyze(tc.sql)
			if err != nil {
				t.Fatalf("Analyze(%q) unexpected error: %v", tc.sql, err)
			}
			if got.Kind != tc.wantKind {
				t.Errorf("Kind = %v, want %v", got.Kind, tc.wantKind)
			}
			if got.Hint != tc.wantHint {
				t.Errorf("Hint = %v, want %v", got.Hint, tc.wantHint)
			}
			if got.ShardKey != tc.wantKey {
				t.Errorf("ShardKey = %q, want %q", got.ShardKey, tc.wantKey)
			}
			if got.ShardKeyParamIdx != tc.wantParamIdx {
				t.Errorf("ShardKeyParamIdx = %d, want %d", got.ShardKeyParamIdx, tc.wantParamIdx)
			}
			if got.TenantValue != tc.wantTenant {
				t.Errorf("TenantValue = %q, want %q", got.TenantValue, tc.wantTenant)
			}
		})
	}
}
