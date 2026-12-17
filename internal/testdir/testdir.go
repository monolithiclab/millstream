// Package testdir gives tests temporary directories under one root per test binary, removed once by Remove from
// TestMain: t.TempDir removes each test's directory as the test ends, which on some file systems costs more than the
// tests that use one.
package testdir

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

var root struct {
	once sync.Once
	dir  string
	err  error
}

// New returns a new, empty directory under the binary's root.
func New(t testing.TB) string {
	t.Helper()
	root.once.Do(func() { root.dir, root.err = os.MkdirTemp("", "millstream-test-") })
	if root.err != nil {
		t.Fatal(root.err)
	}
	dir, err := os.MkdirTemp(root.dir, "")
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// Remove removes the root and every directory New made; TestMain calls it once the tests ended.
func Remove() {
	if root.dir != "" {
		_ = os.RemoveAll(root.dir)
	}
}

// Shared returns the path of a directory named name, the same for every test of the binary and not created yet:
// what writes into it creates it. It is for the content-addressed stores a test only fills (a package directory
// holds read-only dir/<hash> directories, which a second test finds in place), never for a test that reads back
// what it wrote or lists the directory.
func Shared(t testing.TB, name string) string {
	t.Helper()
	root.once.Do(func() { root.dir, root.err = os.MkdirTemp("", "millstream-test-") })
	if root.err != nil {
		t.Fatal(root.err)
	}
	return filepath.Join(root.dir, "shared-"+name)
}
