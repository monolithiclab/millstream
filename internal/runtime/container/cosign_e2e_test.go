//go:build e2e && unix

package container

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/monolithiclab/millstream/internal/runtime/exec"
)

// scriptCosign returns a verifier whose cosign is a shell script, run in dir.
func scriptCosign(t *testing.T, script string) (c *Cosign, dir string) {
	t.Helper()
	dir = t.TempDir()
	script = "#!/bin/sh\ncd '" + dir + "'\n" + script + "\n"
	if err := os.WriteFile(filepath.Join(dir, "cosign"), []byte(script), 0o700); err != nil { // #nosec G306 -- a script
		t.Fatal(err)
	}
	return NewCosign(func(k string) (string, bool) { return dir, k == "PATH" }), dir
}

// TestCosignProcessGroup: cosign runs in a process group of its own, out of reach of the signals the node's gets, and
// a cancelled delivery kills the whole group, or the child would hold its output until wait.
func TestCosignProcessGroup(t *testing.T) {
	t.Parallel()
	c, dir := scriptCosign(t, "/bin/sleep 60 &\n/bin/ps -o pgid= -p $$ > tmp\n/bin/mv tmp pgid\nwait")
	c.wait = 30 * time.Second
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Verify(ctx, signed, signer) }()
	var pgid []byte
	for deadline := time.Now().Add(10 * time.Second); pgid == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("cosign did not start")
		}
		pgid, _ = os.ReadFile(filepath.Join(dir, "pgid")) // #nosec G304 -- the test's own directory
	}
	if got, err := strconv.Atoi(strings.TrimSpace(string(pgid))); err != nil || got == syscall.Getpgrp() {
		t.Errorf("cosign's process group %q, %v; the node's is %d", pgid, err, syscall.Getpgrp())
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("cosign's child outlived the cancelled delivery")
	}
}

// TestCosignEnds: killed by a signal, cosign proves nothing and is run again; a success counts even when a child it
// leaves behind holds its output.
func TestCosignEnds(t *testing.T) {
	t.Parallel()
	killed, _ := scriptCosign(t, "kill -TERM $$")
	if err := killed.Verify(t.Context(), signed, signer); exec.ClassOf(err) != exec.ClassSignature || exec.Permanent(err) {
		t.Errorf("killed: %v", err)
	}
	daemon, _ := scriptCosign(t, "/bin/sleep 3 &\nexit 0")
	daemon.wait = 50 * time.Millisecond
	if err := daemon.Verify(t.Context(), signed, signer); err != nil {
		t.Errorf("a child holding the output: %v", err)
	}
}
