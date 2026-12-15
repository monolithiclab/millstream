package stock

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestMain fixes the binary's version, which the handlers put in the User-Agent, before any (parallel) test reads it.
func TestMain(m *testing.M) {
	Version = "1.2.3"
	os.Exit(m.Run())
}

// TestManifests: every stock action has a manifest named millstream/<name> and a handler; Names lists them sorted.
// TestResolveStock (internal/pipeline) parses each manifest through the local actions' parser.
func TestManifests(t *testing.T) {
	t.Parallel()
	names := Names()
	if !slices.Equal(names, []string{"http-fetch", "sink-file", "sink-webhook"}) {
		t.Fatalf("Names() = %v", names)
	}
	if got := slices.Sorted(maps.Keys(handlers)); !slices.Equal(got, names) {
		t.Errorf("handlers for %v, want %v", got, names)
	}
	for _, name := range names {
		m, ok := Manifest(name)
		if !ok || !bytes.Contains(m, []byte("\nname: millstream/"+name+"\n")) {
			t.Errorf("%s: manifest %q", name, m)
		}
	}
	if _, ok := Manifest("nope"); ok {
		t.Error("Manifest(nope) found one")
	}
}

// TestRunUnknown: an unknown name is ErrUnknown, which lists the stock actions.
func TestRunUnknown(t *testing.T) {
	t.Parallel()
	err := Run("nope", strings.NewReader(""), new(bytes.Buffer))
	if !errors.Is(err, ErrUnknown) || !strings.Contains(err.Error(), "http-fetch, sink-file, sink-webhook") {
		t.Errorf("err = %v", err)
	}
}

// transcript is the protocol input for the stock action name: hello with config and the vars site and page, then one
// item per payload, delivery dl_<n> with idempotency key ik_<n>, n counting from 1.
func transcript(name, config string, payloads ...string) string {
	lines := []string{`{"type":"hello","protocol":1,"action":"millstream/` + name + `","config":` + config +
		`,"vars":{"site":"example.com","page":2}}`}
	for i, p := range payloads {
		n := strconv.Itoa(i + 1)
		lines = append(lines, `{"type":"item","delivery":"dl_`+n+`","id":"it_1","key":"k",`+
			`"payload":`+p+`,"attempt":1,"idempotencyKey":"ik_`+n+`"}`)
	}
	return strings.Join(lines, "\n") + "\n"
}
