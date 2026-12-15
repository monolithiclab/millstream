package stock

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// runSink drives sink-file through the SDK's protocol loop with config (JSON, %s replaced by path) and one item per
// payload (transcript), and returns the transcript's lines.
func runSink(t *testing.T, path, config string, payloads ...string) []string {
	t.Helper()
	got, err := runSinkWith(&sinkFile{sync: noSync}, path, config, payloads...)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// noSync skips the sync, which costs milliseconds on a laptop's disk.
func noSync(*os.File) error { return nil }

// runSinkWith is runSink with the handler s, returning a broken protocol as an error, so goroutines can call it.
func runSinkWith(s *sinkFile, path, config string, payloads ...string) ([]string, error) {
	in := transcript("sink-file", strings.ReplaceAll(config, "%s", filepath.ToSlash(path)), payloads...)
	var out strings.Builder
	if err := millstream.RunWithIO(strings.NewReader(in), &out, s.handler()); err != nil {
		return nil, err
	}
	return strings.Split(strings.TrimSpace(out.String()), "\n"), nil
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path) // #nosec G304 -- test file
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// wantDone checks the transcript is ready plus one done per delivery, with no outputs.
func wantDone(t *testing.T, got []string, n int) {
	t.Helper()
	if len(got) != n+1 || got[0] != `{"type":"ready"}` {
		t.Fatalf("transcript %q", got)
	}
	for _, l := range got[1:] {
		if !strings.Contains(l, `"type":"done"`) || strings.Contains(l, `"type":"output"`) {
			t.Errorf("line %s", l)
		}
	}
}

// Test_sinkFileJSONL: each item is one line, in order, with no outputs.
func Test_sinkFileJSONL(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "out.jsonl")
	wantDone(t, runSink(t, path, `{"path":"%s"}`, `{"id":"L1"}`, `{"id": "L2", "price": 2}`, `"L3"`), 3)
	if got, want := readFile(t, path), "{\"id\":\"L1\"}\n{\"id\":\"L2\",\"price\":2}\n\"L3\"\n"; got != want {
		t.Errorf("file %q, want %q", got, want)
	}
}

// Test_sinkFileJSON: the file is a valid array of the items, in order, and no temporary file is left behind.
func Test_sinkFileJSON(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "out.json")
	wantDone(t, runSink(t, path, `{"path":"%s","format":"json"}`, `{"id":"L1"}`, `{"id":"L2"}`, `3`), 3)
	var got []json.RawMessage
	if err := json.Unmarshal([]byte(readFile(t, path)), &got); err != nil || len(got) != 3 || string(got[1]) != `{"id":"L2"}` {
		t.Errorf("file %q, %v", readFile(t, path), err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 { // the file and its lock
		t.Errorf("directory %v, %v", entries, err)
	}
}

// Test_sinkFileRetryAppends: the same delivery twice writes the line twice: at-least-once means duplicates, never loss.
func Test_sinkFileRetryAppends(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "out.jsonl")
	for range 2 {
		wantDone(t, runSink(t, path, `{"path":"%s"}`, `{"id":"L1"}`), 1)
	}
	if got, want := readFile(t, path), "{\"id\":\"L1\"}\n{\"id\":\"L1\"}\n"; got != want {
		t.Errorf("file %q, want %q", got, want)
	}
}

// Test_sinkFileMissingDir: the error names the path, is not retryable, and no directory is created, in both formats.
func Test_sinkFileMissingDir(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"jsonl", "json"} {
		root := t.TempDir()
		path := filepath.Join(root, "out", "x.json")
		got := runSink(t, path, `{"path":"%s","format":"`+format+`"}`, `{}`)
		if len(got) != 2 || !strings.Contains(got[1], `"retryable":false`) || !strings.Contains(got[1], "out/x.json") {
			t.Errorf("%s: transcript %q", format, got)
		}
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
			t.Errorf("%s: root holds %v, %v", format, entries, err)
		}
	}
}

// Test_sinkFileRelativePath: a relative path is a config error, as the working directory is wiped before each delivery.
func Test_sinkFileRelativePath(t *testing.T) {
	t.Parallel()
	got := runSink(t, "out/x.jsonl", `{"path":"%s"}`, `{}`, `{}`)
	for _, l := range got[1:] {
		if !strings.Contains(l, `"retryable":false`) || !strings.Contains(l, `path \"out/x.jsonl\": must be absolute`) {
			t.Errorf("line %s", l)
		}
	}
}

// Test_sinkFileBadFormat: a bad format, a missing path or a wrong type fails every delivery, not retryably.
func Test_sinkFileBadFormat(t *testing.T) {
	t.Parallel()
	for name, config := range map[string]string{
		"format": `{"path":"%s","format":"csv"}`,
		"path":   `{}`,
		"type":   `{"path":3}`,
	} {
		got := runSink(t, filepath.Join(t.TempDir(), "o"), config, `{}`, `{}`)
		if len(got) != 3 {
			t.Fatalf("%s: transcript %q", name, got)
		}
		for _, l := range got[1:] {
			if !strings.Contains(l, `"retryable":false`) || !strings.Contains(l, "config") {
				t.Errorf("%s: line %s", name, l)
			}
		}
	}
}

// Test_sinkFileNotArray: a json file that holds something else is not overwritten.
func Test_sinkFileNotArray(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "out.json")
	if err := os.WriteFile(path, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	got := runSink(t, path, `{"path":"%s","format":"json"}`, `{}`)
	if !strings.Contains(got[1], `"retryable":false`) || readFile(t, path) != "hello" {
		t.Errorf("transcript %q, file %q", got, readFile(t, path))
	}
}

// Test_sinkFileEmptyJSON: an existing empty json file, as touch leaves it, is an empty array, not a foreign file.
func Test_sinkFileEmptyJSON(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "out.json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	wantDone(t, runSink(t, path, `{"path":"%s","format":"json"}`, `{"id":"L1"}`), 1)
	if got, want := readFile(t, path), "[{\"id\":\"L1\"}]\n"; got != want {
		t.Errorf("file %q, want %q", got, want)
	}
}

// Test_sinkFileTornTail: a last line left without its newline ends before the next item, which has its own line.
func Test_sinkFileTornTail(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "out.jsonl")
	if err := os.WriteFile(path, []byte("{\"id\":\"L1\""), 0o600); err != nil {
		t.Fatal(err)
	}
	wantDone(t, runSink(t, path, `{"path":"%s"}`, `{"id":"L2"}`), 1)
	if got, want := readFile(t, path), "{\"id\":\"L1\"\n{\"id\":\"L2\"}\n"; got != want {
		t.Errorf("file %q, want %q", got, want)
	}
}

// Test_sinkFileConcurrent: handlers in parallel on one file lose nothing, in both formats.
func Test_sinkFileConcurrent(t *testing.T) {
	t.Parallel()
	const writers, items = 2, 5
	for _, format := range []string{"jsonl", "json"} {
		path := filepath.Join(t.TempDir(), "out")
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				payloads := make([]string, items)
				for i := range payloads {
					payloads[i] = `{"w":` + strconv.Itoa(w) + `,"i":` + strconv.Itoa(i) + `}`
				}
				if _, err := runSinkWith(&sinkFile{sync: noSync}, path, `{"path":"%s","format":"`+format+`"}`,
					payloads...); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		body := strings.TrimSpace(readFile(t, path))
		var n int
		if format == "json" {
			var all []json.RawMessage
			if err := json.Unmarshal([]byte(body), &all); err != nil {
				t.Fatal(err)
			}
			n = len(all)
		} else {
			n = len(strings.Split(body, "\n"))
		}
		if n != writers*items {
			t.Errorf("%s: %d items, want %d", format, n, writers*items)
		}
	}
}

// Test_sinkFileSyncGatesDone: a failed sync is a retryable error, not done; each jsonl item syncs once, each json
// item twice (the temporary file, then the directory).
func Test_sinkFileSyncGatesDone(t *testing.T) {
	t.Parallel()
	for format, want := range map[string]int{"jsonl": 1, "json": 2} {
		var n int
		counting := &sinkFile{sync: func(*os.File) error { n++; return nil }}
		if _, err := runSinkWith(counting, filepath.Join(t.TempDir(), "o"), `{"path":"%s","format":"`+format+`"}`,
			`{}`); err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Errorf("%s: %d syncs, want %d", format, n, want)
		}
		failing := &sinkFile{sync: func(*os.File) error { return errors.New("disk gone") }}
		got, err := runSinkWith(failing, filepath.Join(t.TempDir(), "o"), `{"path":"%s","format":"`+format+`"}`, `{}`)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || !strings.Contains(got[1], `"retryable":true`) || strings.Contains(got[1], `"done"`) {
			t.Errorf("%s: transcript %q", format, got)
		}
	}
}
