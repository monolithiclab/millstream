package container

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	osexec "os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/runtime/exec"
)

// cosignEnv are the variables of the node's environment cosign receives: the registry credentials it shares with the
// container runtime, where it caches Sigstore's trust root, and the way out of the network. COSIGN_* ones are left
// out on purpose: some weaken the verification.
var cosignEnv = []string{"PATH", "HOME", "TMPDIR", "DOCKER_CONFIG", "REGISTRY_AUTH_FILE", "XDG_RUNTIME_DIR",
	"XDG_CONFIG_HOME", "TUF_ROOT", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
	"SSL_CERT_FILE", "SSL_CERT_DIR"}

// cosignTimeout bounds one verification, which reads the registry and, the first time, Sigstore's trust root;
// cosignWait how long a killed cosign's children (a credential helper) may still hold its output.
const (
	cosignTimeout = time.Minute
	cosignWait    = 2 * time.Second
)

// cosign's exit statuses that say the registry answered and the signature is not there (10) or not the one wanted
// (12). It exits 1 for everything else, an unreachable registry and a failed check alike.
const (
	exitNoSignature = 10
	exitNoMatch     = 12
)

// pinnedImage is an image a signature can name: a repository and the digest the registry knows the image by. It never
// starts with a dash, which cosign would take for a flag.
var pinnedImage = regexp.MustCompile(`^[a-z0-9][^\s@]*@sha256:[0-9a-f]{64}$`)

// Cosign verifies the signatures of registry actions with the machine's cosign (spec section 15.5). It remembers for
// its life what it verified, never a failure, so one Cosign serves a whole process. It is safe for concurrent use.
type Cosign struct {
	env func(string) (string, bool)
	cli runner // nil runs cosign as a process; tests set a fake
	// wait is cosignWait, shorter or longer in tests.
	wait time.Duration

	mu    sync.Mutex
	calls map[signedImage]*verification // under way, or succeeded
}

// signedImage is what one verification proves: that identity, vouched for by issuer, signed the pinned image.
type signedImage struct {
	image string
	pipeline.Signature
}

// verification is one run of cosign, shared by the deliveries that need its answer.
type verification struct {
	done chan struct{} // closed once err is set
	err  error
	// abandoned says the delivery running it was cancelled, which proves nothing to the others: they run it again.
	abandoned bool
}

// NewCosign returns a verifier running the cosign found on the PATH env resolves, looked up again by each
// verification, so that installing it needs no restart.
func NewCosign(env func(string) (string, bool)) *Cosign {
	return &Cosign{env: env, wait: cosignWait, calls: map[signedImage]*verification{}}
}

// FindCosign returns the path of the machine's cosign; ok is false when it is not installed.
func FindCosign(env func(string) (string, bool)) (bin string, ok bool) {
	path, _ := env("PATH")
	return exec.LookPath("cosign", path)
}

// Verify checks that image, a pinned reference, carries the signature sig. Its error is a RuntimeError of class
// signature, permanent when trying again cannot help: no cosign, no digest to check, or cosign saying that the
// signature is missing or another's. Any other failure may be an outage, and is not.
func (c *Cosign) Verify(ctx context.Context, image string, sig pipeline.Signature) error {
	key := signedImage{image, sig}
	for {
		c.mu.Lock()
		v, shared := c.calls[key]
		if !shared {
			v = &verification{done: make(chan struct{})}
			c.calls[key] = v
		}
		c.mu.Unlock()
		if !shared {
			v.err = c.verify(ctx, image, sig)
			v.abandoned = v.err != nil && ctx.Err() != nil
			if v.err != nil {
				c.mu.Lock()
				delete(c.calls, key)
				c.mu.Unlock()
			}
			close(v.done)
			return v.err
		}
		select {
		case <-ctx.Done():
			return signatureErr(false, "%w", ctx.Err())
		case <-v.done:
			if !v.abandoned {
				return v.err
			}
		}
	}
}

// verify runs cosign once.
func (c *Cosign) verify(ctx context.Context, image string, sig pipeline.Signature) error {
	switch {
	case sig.Identity == "" || sig.Issuer == "": // never a verification that accepts any signer
		return signatureErr(true, "the signature of %s names no identity or no issuer", image)
	case strings.HasPrefix(image, "sha256:"):
		return signatureErr(true, "image %s is known only by its local id: an image never pushed has no digest a "+
			"signature can name", image)
	case !pinnedImage.MatchString(image):
		return signatureErr(true, "image %q is not a repository pinned by digest", image)
	}
	bin, ok := FindCosign(c.env)
	if !ok {
		return signatureErr(true, "cosign is not on this node's PATH: it verifies the signature of %s before running it",
			image)
	}
	ctx, cancel := context.WithTimeout(ctx, cosignTimeout)
	defer cancel()
	// cosign looks for the identity anywhere in the certificate's: the group anchors every branch of the expression.
	// #nosec G204 -- the operator's cosign with arguments we build
	cmd := osexec.CommandContext(ctx, bin, "verify", "--certificate-identity-regexp=^(?:"+sig.Identity+")$",
		"--certificate-oidc-issuer="+sig.Issuer, image)
	cmd.Env, cmd.WaitDelay = envOf(c.env, cosignEnv), c.wait
	// In a group of its own, a signal to the node's (Ctrl-C, a service stopping) lets the delivery drain.
	exec.SetProcessGroup(cmd)
	cmd.Cancel = func() error {
		exec.KillProcessGroup(cmd.Process)
		return nil
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := run(c.cli, cmd)
	switch {
	case err == nil, ctx.Err() == nil && errors.Is(err, osexec.ErrWaitDelay) && cmd.ProcessState.Success():
		return nil // in the second case a child outlives it (a credential helper's daemon), holding its output
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return signatureErr(false, "cosign did not verify %s within %s", image, cosignTimeout)
	case ctx.Err() != nil:
		return signatureErr(false, "%w", ctx.Err())
	}
	exit, _ := errors.AsType[interface {
		error
		ExitCode() int // -1 when a signal ended it
	}](err)
	refused := exit != nil && (exit.ExitCode() == exitNoSignature || exit.ExitCode() == exitNoMatch)
	// cosign prints its error twice.
	msg, _, _ := strings.Cut(stderr.String(), "\nerror during command execution:")
	return signatureErr(refused, "cosign did not verify %s as signed by %s (%s): %w: %s", image, sig.Identity, sig.Issuer,
		err, strings.TrimSpace(msg))
}

func signatureErr(permanent bool, format string, args ...any) error {
	return &exec.RuntimeError{Class: exec.ClassSignature, Permanent: permanent, Err: fmt.Errorf(format, args...)}
}
