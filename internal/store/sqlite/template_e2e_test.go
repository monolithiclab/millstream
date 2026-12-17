//go:build e2e

package sqlite

import (
	"context"
	"database/sql"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/monolithiclab/millstream/internal/store/sqlstore"
)

// The embedded template image has the schema and recorded versions the migrations build now.
func TestTemplateImageSchema(t *testing.T) {
	tmpl, err := memoryTemplate()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describe(t, tmpl), describe(t, migrated(t)); got != want {
		t.Fatalf("template.db is stale, rewrite it: go test ./internal/store/sqlite -run TestTemplateImage -update"+
			"\ngot:  %s\nwant: %s", got, want)
	}
}

// A database v0.1 created, at schema version 1, migrates with its rows: its proposals have no outcome.
func TestMigrateV01(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	initial, err := fs.ReadFile(migrations, "migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	v01 := fstest.MapFS{"migrations/001_init.sql": {Data: initial}}
	if err := sqlstore.Migrate(ctx, db, dialect, v01); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO proposals (id, pipeline, kind, base_revision, patch, patch_sha256,
		paths, steps, rationale, insights, fingerprint, state, report, created_by, created_at, updated_at)
		VALUES ('p1', 'listings', 'config', '', '', '', '[]', '[]', '', '[]', '', 'accepted', 'null', '', '', '')`); err != nil {
		t.Fatal(err)
	}
	if err := sqlstore.Migrate(ctx, db, dialect, migrations); err != nil {
		t.Fatal(err)
	}
	var outcome string
	if err := db.QueryRowContext(ctx, `SELECT outcome FROM proposals WHERE id = 'p1'`).Scan(&outcome); err != nil ||
		outcome != "null" {
		t.Fatalf("outcome = %q, %v; want null", outcome, err)
	}
}
