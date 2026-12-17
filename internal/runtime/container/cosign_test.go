package container

import (
	"context"
	"errors"
	"fmt"
	"os"
	osexec "os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/runtime/exec"
)

// cosignFunc is cosign in-process.
type cosignFunc func(cmd *osexec.Cmd) error

func (f cosignFunc) Run(cmd *osexec.Cmd) error { return f(cmd) }

var (
	signed      = "ghcr.io/org/actions/score@sha256:" + strings.Repeat("a", 64)
	otherSigned = "ghcr.io/org/actions/score@sha256:" + strings.Repeat("b", 64)
	signer      = pipeline.Signature{Identity: `^https://github\.com/org/.*$`, Issuer: "https://issuer.example"}
)

// exitError is a process that ended with that status, -1 when a signal ended it.
type exitError int

func (e exitError) Error() string { return fmt.Sprintf("exit status %d", int(e)) }
func (e exitError) ExitCode() int { return int(e) }

// newCosign returns a verifier whose cosign, found on its PATH, is f.
func newCosign(t *testing.T, f cosignFunc) *Cosign {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cosign"), nil, 0o700); err != nil { // #nosec G306 -- found, never run
		t.Fatal(err)
	}
	env := map[string]string{"PATH": dir, "HOME": "/home/n", "COSIGN_EXPERIMENTAL": "1", "SECRET": "s"}
	c := NewCosign(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	c.cli = f
	return c
}

// wantSignatureErr checks that err is a signature failure saying want, permanent or not.
func wantSignatureErr(t *testing.T, err error, permanent bool, want string) {
	t.Helper()
	if err == nil || exec.ClassOf(err) != exec.ClassSignature || exec.Permanent(err) != permanent ||
		!strings.Contains(err.Error(), want) {
		t.Errorf("error %v (permanent %v), want %q, permanent %v", err, exec.Permanent(err), want, permanent)
	}
}

// TestCosignVerify: cosign gets the pinned image and the policy, its identity anchored, and an environment without the
// variables that could weaken it. A success is remembered for that image and policy alone, a failure never.
func TestCosignVerify(t *testing.T) {
	t.Parallel()
	var calls [][]string
	refuse := true
	c := newCosign(t, func(cmd *osexec.Cmd) error {
		calls = append(calls, cmd.Args[1:])
		if len(cmd.Env) != 2 || cmd.Env[1] != "HOME=/home/n" {
			t.Errorf("environment %q", cmd.Env)
		}
		if refuse {
			fmt.Fprint(cmd.Stderr, "Error: no signatures found\nerror during command execution: no signatures found\n")
			return exitError(10)
		}
		return nil
	})
	err := c.Verify(t.Context(), signed, signer)
	wantSignatureErr(t, err, true, "exit status 10: Error: no signatures found")
	if strings.Contains(err.Error(), "during command execution") {
		t.Errorf("cosign's error is repeated: %v", err)
	}
	refuse = false
	other := pipeline.Signature{Identity: "^else$", Issuer: signer.Issuer}
	for _, v := range []struct {
		image string
		sig   pipeline.Signature
	}{{signed, signer}, {signed, signer}, {otherSigned, signer}, {signed, other}} {
		if err := c.Verify(t.Context(), v.image, v.sig); err != nil {
			t.Fatal(err)
		}
	}
	if len(calls) != 4 {
		t.Fatalf("%d runs of cosign, want the refused one, then one for each image and signer: %q", len(calls), calls)
	}
	if want := []string{"verify", `--certificate-identity-regexp=^(?:^https://github\.com/org/.*$)$`,
		"--certificate-oidc-issuer=https://issuer.example", signed}; !slices.Equal(calls[1], want) {
		t.Fatalf("cosign %q, want %q", calls[1], want)
	}
}

// TestCosignRetryable: only cosign saying the signature is missing or another's is final; an unreachable registry (1),
// a signal (-1) or a cosign that does not start may not be.
func TestCosignRetryable(t *testing.T) {
	t.Parallel()
	var err error
	c := newCosign(t, func(*osexec.Cmd) error { return err })
	for failure, permanent := range map[error]bool{exitError(10): true, exitError(12): true, exitError(1): false,
		exitError(-1): false, errors.New("fork failed"): false} {
		err = failure
		wantSignatureErr(t, c.Verify(t.Context(), signed, signer), permanent, failure.Error())
	}
}

// TestCosignRefusals: what cosign cannot check is refused without running it.
func TestCosignRefusals(t *testing.T) {
	t.Parallel()
	c := newCosign(t, func(*osexec.Cmd) error {
		t.Error("cosign ran")
		return nil
	})
	for _, tt := range []struct {
		image string
		sig   pipeline.Signature
		want  string
	}{
		{"sha256:" + strings.Repeat("a", 64), signer, "known only by its local id"},
		{"ghcr.io/org/score:1.0.0", signer, "not a repository pinned by digest"},
		{"--key=x@sha256:" + strings.Repeat("a", 64), signer, "not a repository pinned by digest"},
		{signed, pipeline.Signature{Issuer: "https://i"}, "names no identity"},
		{signed, pipeline.Signature{Identity: "^a$"}, "no issuer"},
	} {
		wantSignatureErr(t, c.Verify(t.Context(), tt.image, tt.sig), true, tt.want)
	}
	missing := NewCosign(func(string) (string, bool) { return "", false })
	wantSignatureErr(t, missing.Verify(t.Context(), signed, signer), true, "cosign is not on this node's PATH")
}

// TestCosignShared: deliveries needing the same answer share one run of cosign; one cancelled leaves the others to
// run it again; one that takes too long is retryable.
func TestCosignShared(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	var fail atomic.Bool
	took := time.Second
	c := newCosign(t, func(*osexec.Cmd) error {
		runs.Add(1)
		time.Sleep(took)
		if fail.Load() {
			return errors.New("signal: killed")
		}
		return nil
	})
	synctest.Test(t, func(t *testing.T) {
		errs := make(chan error)
		verify := func(ctx context.Context, image string) { errs <- c.Verify(ctx, image, signer) }
		for range 3 {
			go verify(t.Context(), signed)
		}
		for range 3 {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
		if n := runs.Load(); n != 1 {
			t.Errorf("three concurrent verifications ran cosign %d times", n)
		}

		fail.Store(true)
		ctx, cancel := context.WithCancel(t.Context())
		go verify(ctx, otherSigned)
		synctest.Wait()
		go verify(t.Context(), otherSigned)
		synctest.Wait()
		cancel()
		if err := <-errs; !errors.Is(err, context.Canceled) || exec.Permanent(err) {
			t.Errorf("the cancelled delivery: %v", err)
		}
		fail.Store(false)
		if err := <-errs; err != nil {
			t.Errorf("the delivery waiting on a cancelled one: %v", err)
		}

		fail.Store(true)
		took = 2 * cosignTimeout
		wantSignatureErr(t, c.Verify(t.Context(), strings.Replace(signed, "score", "slow", 1), signer), false,
			"did not verify")
	})
}

// TestLauncherVerifies: the container of an action that must carry a signature starts only once it is verified, and
// never without a verifier.
func TestLauncherVerifies(t *testing.T) {
	t.Parallel()
	spec := exec.Spec{Action: "lab/score", Kind: pipeline.KindContainer, Image: signed, Signature: &signer}
	refused := true
	l := Launcher{Cosign: newCosign(t, func(*osexec.Cmd) error {
		if refused {
			return exitError(12)
		}
		return nil
	})}
	if cmd, err := (Launcher{}).Command(t.Context(), spec, "/w"); cmd != nil {
		t.Error("a command without a verifier")
	} else {
		wantSignatureErr(t, err, true, "nothing verifies it here")
	}
	if cmd, err := l.Command(t.Context(), spec, "/w"); cmd != nil {
		t.Error("a command for a refused signature")
	} else {
		wantSignatureErr(t, err, true, "exit status 12")
	}
	refused = false
	if cmd, err := l.Command(t.Context(), spec, "/w"); err != nil || cmd.Args[len(cmd.Args)-1] != signed {
		t.Errorf("verified: %v, %v", cmd, err)
	}
}
