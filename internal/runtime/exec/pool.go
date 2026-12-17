package exec

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
)

const (
	// DefaultMaxIdle is how many idle processes a Pool keeps by default. Each step of each pipeline has processes of
	// its own, so a cap under the number of steps at work starts a process for nearly every delivery.
	DefaultMaxIdle = 32
	// idleTimeout is how long an idle process is kept: what the steps at work reuse stays, the rest frees its memory.
	idleTimeout = time.Minute
)

// PoolOptions configure a Pool.
type PoolOptions struct {
	Options
	// MaxIdle caps the idle processes kept for reuse; the least recently used is closed first. Runs with other
	// vars or revisions key other processes, so without a cap a burst of them would hold that many processes. A node
	// passes its slots when they are more than the default.
	MaxIdle int
}

// Pool runs deliveries on action processes. A long-lived process is reused only for the same launch spec: action
// digest, image, command, network, mounts, environment, config, vars and lessons (spec section 6.5), and serves one
// delivery at a time: concurrent deliveries of one key run on as many processes. A process that fails a delivery in the
// runtime is dropped, so the next delivery spawns a fresh one. A perItem action gets a fresh process for every
// delivery, closed after it.
type Pool struct {
	opts PoolOptions

	mu     sync.Mutex
	idle   []idleProcess // least recently used first
	reaper *time.Timer   // closes the processes idle for idleTimeout; nil while none is idle
	closed bool
}

type idleProcess struct {
	key   string
	p     *Process
	since time.Time
}

// ErrPoolClosed is returned by Deliver after Close.
var ErrPoolClosed = errors.New("process pool closed")

// NewPool returns an empty pool.
func NewPool(opts PoolOptions) *Pool {
	opts.Options = opts.withDefaults()
	if opts.MaxIdle <= 0 {
		opts.MaxIdle = DefaultMaxIdle
	}
	return &Pool{opts: opts}
}

// Deliver runs d on a process for spec: an idle one with the same key, else a new one. Its errors are those of
// Start and Process.Deliver.
func (pl *Pool) Deliver(ctx context.Context, spec Spec, d Delivery) (Result, error) {
	if spec.Lifecycle == pipeline.LifecyclePerItem {
		p, err := Start(ctx, spec, pl.opts.Options)
		if err != nil {
			return Result{}, err
		}
		res, err := p.Deliver(ctx, d)
		pl.closeLogged(p)
		return res, err
	}
	key, err := poolKey(spec)
	if err != nil {
		return Result{}, err
	}
	p, err := pl.acquire(ctx, key, spec)
	if err != nil {
		return Result{}, err
	}
	res, err := p.Deliver(ctx, d)
	if !p.Alive() {
		pl.closeLogged(p)
		return res, err
	}
	pl.release(key, p) // an error that left the process healthy (permanent, artifact) is the delivery's alone
	return res, err
}

func (pl *Pool) acquire(ctx context.Context, key string, spec Spec) (*Process, error) {
	var stale []*Process
	defer func() {
		for _, p := range stale {
			pl.closeLogged(p)
		}
	}()
	pl.mu.Lock()
	if pl.closed {
		pl.mu.Unlock()
		return nil, ErrPoolClosed
	}
	for i := len(pl.idle) - 1; i >= 0; i-- {
		ip := pl.idle[i]
		if ip.key != key {
			continue
		}
		pl.idle = append(pl.idle[:i], pl.idle[i+1:]...)
		if ip.p.Alive() {
			pl.mu.Unlock()
			return ip.p, nil
		}
		stale = append(stale, ip.p) // exited while idle: replaced below
	}
	pl.mu.Unlock()
	return Start(ctx, spec, pl.opts.Options)
}

func (pl *Pool) release(key string, p *Process) {
	var evicted []*Process
	pl.mu.Lock()
	if pl.closed {
		evicted = append(evicted, p)
	} else {
		pl.idle = append(pl.idle, idleProcess{key: key, p: p, since: time.Now()})
		for len(pl.idle) > pl.opts.MaxIdle {
			evicted = append(evicted, pl.idle[0].p)
			pl.idle = pl.idle[1:]
		}
		if pl.reaper == nil {
			pl.reaper = time.AfterFunc(idleTimeout, pl.reap)
		}
	}
	pl.mu.Unlock()
	for _, e := range evicted {
		pl.closeLogged(e)
	}
}

// reap closes the processes idle for idleTimeout, and comes back when the next one will be.
func (pl *Pool) reap() {
	pl.mu.Lock()
	n := 0
	for n < len(pl.idle) && time.Since(pl.idle[n].since) >= idleTimeout {
		n++
	}
	expired := slices.Clone(pl.idle[:n])
	pl.idle = slices.Delete(pl.idle, 0, n)
	pl.reaper = nil
	if len(pl.idle) > 0 {
		pl.reaper = time.AfterFunc(time.Until(pl.idle[0].since.Add(idleTimeout)), pl.reap)
	}
	pl.mu.Unlock()
	for _, ip := range expired {
		pl.closeLogged(ip.p)
	}
}

// Close closes the idle processes; processes serving a delivery are closed when it ends.
func (pl *Pool) Close() error {
	pl.mu.Lock()
	idle := pl.idle
	pl.idle, pl.closed = nil, true
	if pl.reaper != nil {
		pl.reaper.Stop()
	}
	pl.mu.Unlock()
	var errs []error
	for _, ip := range idle {
		errs = append(errs, ip.p.Close())
	}
	return errors.Join(errs...)
}

func (pl *Pool) closeLogged(p *Process) {
	if err := p.Close(); err != nil {
		pl.opts.Logger.Warn("close action process", "error", err.Error())
	}
}

// poolKey hashes the whole spec: what runs (kind, digest, image, command, directory), what it can reach (network,
// mounts, environment, so rotated secrets start a new process) and what hello tells it (config, vars, lessons). Two
// pipelines with equal actions but other secrets or mounts never share a process, and a field added to Spec keys
// reuse by default. encoding/json sorts map keys, so equal maps encode alike; the key is a hash, so the
// environment's values never appear in it.
func poolKey(spec Spec) (string, error) {
	enc, err := json.Marshal(spec)
	if err != nil {
		return "", fmt.Errorf("action %s: encode its launch spec: %w", spec.Action, err)
	}
	sum := sha256.Sum256(enc)
	return hex.EncodeToString(sum[:]), nil
}
