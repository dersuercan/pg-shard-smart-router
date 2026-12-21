package config

import (
	"testing"
	"time"
)

func TestParseAndDefaults(t *testing.T) {
	raw := []byte(`
shards:
  - id: shard-0
    primary:
      host: 127.0.0.1
      port: 5433
      user: postgres
      password: secret
      database: app
    replicas:
      - host: 127.0.0.1
        port: 5434
        user: postgres
        password: secret
        database: app
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Server.ListenAddr != ":6432" {
		t.Errorf("expected default listen_addr :6432, got %q", cfg.Server.ListenAddr)
	}
	if cfg.Routing.ShardKeyColumn != "tenant_id" {
		t.Errorf("expected default shard_key_column tenant_id, got %q", cfg.Routing.ShardKeyColumn)
	}
	if cfg.Routing.RYOWWindow != 2*time.Second {
		t.Errorf("expected default ryow_window 2s, got %v", cfg.Routing.RYOWWindow)
	}
	if cfg.Shards[0].Primary.ID != "shard-0-primary" {
		t.Errorf("expected generated primary id shard-0-primary, got %q", cfg.Shards[0].Primary.ID)
	}
	if cfg.Shards[0].Replicas[0].ID != "shard-0-replica-0" {
		t.Errorf("expected generated replica id shard-0-replica-0, got %q", cfg.Shards[0].Replicas[0].ID)
	}
}

func TestValidateRejectsInvalid(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "no shards",
			yaml: "shards: []",
		},
		{
			name: "duplicate shard ids",
			yaml: `
shards:
  - id: s1
    primary: { host: localhost, port: 5432, user: pg, database: app }
  - id: s1
    primary: { host: localhost, port: 5433, user: pg, database: app }
`,
		},
		{
			name: "missing host",
			yaml: `
shards:
  - id: s1
    primary: { port: 5432, user: pg, database: app }
`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.yaml)); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}
