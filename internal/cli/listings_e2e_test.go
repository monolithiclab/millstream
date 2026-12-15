//go:build e2e

package cli

import (
	"context"
	"encoding/json"
	"os"
	osexec "os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/monolithiclab/millstream/internal/agent"
	"github.com/monolithiclab/millstream/internal/testdir"
)

// Test_initListings: the listings example scaffolds under the name given, passes check and runs --once offline with
// its own environment file: the crawl's Python action reads the bundled listings, the score agent replays the
// package's recordings with no model and no key, and the shortlist parks in the inbox, where run --once stops waiting
// (exit 1, the run waits on reviews). A last step writes the approved listings with millstream/sink-file: with two of
// the three approved and one rejected, the resumed run settles with one line per approved listing in the file.
func Test_initListings(t *testing.T) {
	t.Parallel()
	if _, err := osexec.LookPath("python3"); err != nil {
		t.Skip("python3 is not on PATH: the example's crawl action needs it")
	}
	parent := testdir.New(t)
	out, _ := mustRun(t, 0, "init", "pipeline", "houses", "--from", "listings", "--dir", parent)
	pkg := filepath.Join(parent, "houses")
	if !strings.HasPrefix(out, "created "+pkg+", the listings example\n") {
		t.Fatalf("init: %q", out)
	}
	sink := filepath.Join(t.TempDir(), "approved.jsonl")
	data, err := os.ReadFile(filepath.Join(pkg, "pipeline.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// The step goes after review, the last one, before the file's budget.
	step := "\n  export:\n    action: millstream/sink-file\n    in: listings.approved\n    config: { path: " +
		sink + " }\n\nbudget:"
	data = []byte(strings.Replace(string(data), "\n\nbudget:", step, 1))
	if err := os.WriteFile(filepath.Join(pkg, "pipeline.yaml"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, errOut := mustRun(t, 0, "check", pkg); !strings.Contains(errOut, "houses: 0 errors") {
		t.Fatalf("check: %s", errOut)
	}
	db := dsn(migratedDB(t))
	env := map[string]string{agent.EnvHarnessMode: agent.ModeReplay, agent.EnvHarnessDir: filepath.Join(pkg, "recordings")}
	code, out, errOut := runCLICtx(t, context.Background(), env, "--db", db, "--env-file",
		filepath.Join(pkg, "millstream.yaml"), "run", "--once", "--request-id", "r1", pkg)
	want := "houses run_r1_adhoc waitingReview\n  listings.raw 6\n  listings.scored 6\n  listings.shortlist 3\n" +
		"  listings.unique 6\n  trigger.adhoc 1\n"
	if code != 1 || out != want {
		t.Fatalf("run --once: code %d\nstdout:\n%s\nstderr:\n%s", code, out, errOut)
	}
	out, _ = mustRun(t, 0, "--db", db, "inbox")
	if lines := splitLines(out); len(lines) != 4 || !strings.Contains(out, "L1004: 45 m² in Lille at 150000 EUR, "+
		"score 84") {
		t.Fatalf("inbox:\n%s", out)
	}
	out, _ = mustRun(t, 0, "--db", db, "inbox", "--json")
	var approved []string
	for i, line := range splitLines(out) {
		var r reviewJSON
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("inbox line %q: %v", line, err)
		}
		if i == 0 {
			mustRun(t, 0, "--db", db, "inbox", "reject", r.DeliveryID, "--as", "ana", "--reason", "overpriced")
			continue
		}
		mustRun(t, 0, "--db", db, "inbox", "approve", r.DeliveryID, "--as", "ana")
		var l struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(r.Item.Payload, &l); err != nil {
			t.Fatal(err)
		}
		approved = append(approved, l.ID)
	}
	if len(approved) != 2 {
		t.Fatalf("%d approved, want 2 of the 3 parked:\n%s", len(approved), out)
	}
	code, out, errOut = runCLICtx(t, context.Background(), env, "--db", db, "--env-file",
		filepath.Join(pkg, "millstream.yaml"), "run", "--once", "--request-id", "r1", pkg)
	if code != 0 || !strings.Contains(out, "listings.approved 2") {
		t.Fatalf("the resumed run: code %d\nstdout:\n%s\nstderr:\n%s", code, out, errOut)
	}
	written, err := os.ReadFile(sink) // #nosec G304 -- the test's own file
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, line := range splitLines(string(written)) {
		var l struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("line %q: %v", line, err)
		}
		keys = append(keys, l.ID)
	}
	slices.Sort(keys)
	slices.Sort(approved)
	if !slices.Equal(keys, approved) {
		t.Errorf("the file holds %v, want the approved %v:\n%s", keys, approved, written)
	}
}
