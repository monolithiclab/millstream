package stock

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"
)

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

// TestRunUnknown: an unknown name exits with the usage status and lists the stock actions.
func TestRunUnknown(t *testing.T) {
	t.Parallel()
	var out, errOut bytes.Buffer
	if code := Run(t.Context(), "nope", "dev", strings.NewReader(""), &out, &errOut); code != 2 ||
		!strings.Contains(errOut.String(), "http-fetch, sink-file, sink-webhook") {
		t.Errorf("exit %d, stderr %q", code, errOut.String())
	}
}
