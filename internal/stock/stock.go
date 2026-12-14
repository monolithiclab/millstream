// Package stock holds the stock actions built into the binary (spec section 6.2): http-fetch, sink-file and
// sink-webhook. A step references one as millstream/<name>; it runs as the binary's hidden "millstream action
// <name>", so it needs no registry, container runtime or build, and its version is the binary's.
package stock

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"strings"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// manifests holds <name>/action.yaml for each stock action.
//
//go:embed */action.yaml
var manifests embed.FS

// handlers makes each stock action's handler for the binary's version.
var handlers = map[string]func(version string) millstream.Handler{
	"http-fetch":   notImplemented("http-fetch"),
	"sink-file":    notImplemented("sink-file"),
	"sink-webhook": notImplemented("sink-webhook"),
}

// Names lists the stock actions, sorted.
func Names() []string {
	entries, err := fs.ReadDir(manifests, ".")
	if err != nil {
		panic(err) // the embedded root always reads
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

// Manifest returns the action.yaml of the stock action name; ok is false when there is none.
func Manifest(name string) (data []byte, ok bool) {
	data, err := manifests.ReadFile(name + "/action.yaml")
	return data, err == nil
}

// Run serves the action protocol for the stock action name over stdin and stdout until shutdown, and returns the
// exit status: 2 for an unknown name, 1 when the protocol broke, reported on stderr.
func Run(_ context.Context, name, version string, stdin io.Reader, stdout, stderr io.Writer) int {
	newHandler, ok := handlers[name]
	if !ok {
		fmt.Fprintf(stderr, "no stock action %q: want one of %s\n", name, strings.Join(Names(), ", "))
		return 2
	}
	if err := millstream.RunWithIO(stdin, stdout, newHandler(version)); err != nil {
		fmt.Fprintf(stderr, "stock action %s: %v\n", name, err)
		return 1
	}
	return 0
}

// notImplemented is the handler of a stock action not written yet: every item fails.
func notImplemented(name string) func(string) millstream.Handler {
	return func(string) millstream.Handler {
		return func(millstream.Context, json.RawMessage) ([]millstream.Keyed[json.RawMessage], error) {
			return nil, fmt.Errorf("stock action %s is not implemented yet", name)
		}
	}
}
