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
	"github.com/monolithiclab/millstream/internal/stock"
	"github.com/monolithiclab/millstream/internal/testdir"
)

// Test_stockConformance: every stock action passes the protocol conformance suite, run as this test binary's action
// subcommand (TestMain), as the engine runs it as the millstream binary's.
func Test_stockConformance(t *testing.T) {
	t.Parallel()
	for _, name := range stock.Names() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, errOut := mustRun(t, 0, "test", "action", "millstream/"+name, "--conformance")
			if !strings.Contains(out, "PASS ready:") || !strings.Contains(errOut, "millstream/"+name+": conformant") {
				t.Errorf("stdout:\n%s\nstderr: %s", out, errOut)
			}
		})
	}
}

// Test_referenceSinkFile: the listings example with a last step writing the approved listings with
// millstream/sink-file. Its run waits on the three shortlisted listings; two approved and one rejected, the run
// resumes and settles with one line per approved listing in the file.
func Test_referenceSinkFile(t *testing.T) {
	t.Parallel()
	if _, err := osexec.LookPath("python3"); err != nil {
		t.Skip("python3 is not on PATH: the example's crawl action needs it")
	}
	parent := testdir.New(t)
	mustRun(t, 0, "init", "pipeline", "houses", "--from", "listings", "--dir", parent)
	pkg := filepath.Join(parent, "houses")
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
	db := dsn(migratedDB(t))
	env := map[string]string{agent.EnvHarnessMode: agent.ModeReplay, agent.EnvHarnessDir: filepath.Join(pkg, "recordings")}
	runOnce := func(want int) string {
		t.Helper()
		code, out, errOut := runCLICtx(t, context.Background(), env, "--db", db, "--env-file",
			filepath.Join(pkg, "millstream.yaml"), "run", "--once", "--request-id", "r1", pkg)
		if code != want {
			t.Fatalf("run --once: code %d, want %d\nstdout:\n%s\nstderr:\n%s", code, want, out, errOut)
		}
		return out
	}
	runOnce(1) // the run waits on the shortlist's reviews
	out, _ := mustRun(t, 0, "--db", db, "inbox", "--json")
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
	if out := runOnce(0); !strings.Contains(out, "listings.approved 2") {
		t.Fatalf("the resumed run:\n%s", out)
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
