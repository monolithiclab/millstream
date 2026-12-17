//go:build e2e

package postgres_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/monolithiclab/millstream/internal/store/postgres"
	"github.com/monolithiclab/millstream/internal/store/postgres/pgtest"
)

// A database at v0.1's schema, version 1, migrates when an engine opens it, with its rows: its proposals have no
// outcome.
func TestMigrateV01(t *testing.T) {
	ctx := context.Background()
	dsn := pgtest.DSN(t)
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	// Back to version 1: what the migrations since added goes.
	_, err = c.Exec(ctx, `ALTER TABLE proposals DROP COLUMN outcome; DROP INDEX deliveries_finished;
		DELETE FROM schema_version WHERE version > 1;
		INSERT INTO proposals (id, pipeline, kind, base_revision, patch, patch_sha256, paths, steps, rationale, insights,
			fingerprint, state, report, created_by, created_at, updated_at)
		VALUES ('p1', 'listings', 'config', '', '', '', '[]', '[]', '', '[]', '', 'accepted', 'null', '', now(), now())`)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	s := openStore(t, ctx, dsn, postgres.Options{})
	if p, err := s.Proposal(ctx, "p1"); err != nil || p.Outcome != nil {
		t.Fatalf("proposal = %+v, %v; want it without an outcome", p, err)
	}
}
