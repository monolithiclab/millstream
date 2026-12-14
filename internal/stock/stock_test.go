package stock

import (
	"bytes"
	"errors"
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

// TestRunUnknown: an unknown name is ErrUnknown, which lists the stock actions.
func TestRunUnknown(t *testing.T) {
	t.Parallel()
	err := Run("nope", strings.NewReader(""), new(bytes.Buffer))
	if !errors.Is(err, ErrUnknown) || !strings.Contains(err.Error(), "http-fetch, sink-file, sink-webhook") {
		t.Errorf("err = %v", err)
	}
}
