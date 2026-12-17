// Package exec is the action process runtime (spec sections 6.3 to 6.5): it runs an action as a child process
// speaking the JSON-lines protocol of internal/protocol on its stdin and stdout, one delivery at a time. A Launcher
// says how the process starts: ExecLauncher runs the action's command directly, the container package runs it under
// Docker or Podman; everything else is shared. Anything that goes wrong below the action itself (no ready, a
// timeout, an exit mid-delivery, a protocol violation) is a RuntimeError: the process is killed and never reused,
// and the delivery is retried. An action's own error message is an ActionError
// in the Result, retryable as the action says. The process's stderr is re-emitted line by line through slog with
// the delivery's keys; payloads are never logged. A Pool keeps long-lived processes for reuse.
package exec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	osexec "os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/protocol"
	"github.com/monolithiclab/millstream/internal/store"
)

// Default timeouts (docs/reference/action-protocol.md, ordering; spec section 6.5).
const (
	DefaultReadyTimeout    = 10 * time.Second
	DefaultShutdownTimeout = 5 * time.Second
)

// Spec says which process to run: the action, its command and the hello it receives.
type Spec struct {
	Action  string
	Version string
	// Kind is the runtime that starts the process: pipeline.KindExec (also when empty) or pipeline.KindContainer.
	// Options.Launchers maps it to a Launcher.
	Kind string
	// Digest identifies the action's content; with the rest of the spec it keys process reuse (Pool).
	Digest string
	// Command is the program and its arguments; for a container, the command run in the image, empty for the
	// image's own.
	Command []string
	// Image is a container action's image, pinned by digest (an image id or repository@digest).
	Image string
	// Signature is the signature Image must carry: its launcher verifies it before the container starts. Nil for an
	// action that needs none.
	Signature *pipeline.Signature
	// Network gives a container action the network; it has none otherwise.
	Network bool
	// Mounts are a container's directories and files besides its working directory, such as the agent adapter
	// and the package it reads (spec section 7.3).
	Mounts []Mount
	// Dir is an exec process's working directory: the action directory on disk, or its MILLSTREAM_WORKDIR when
	// empty (a stock action has no directory).
	Dir string
	// Lifecycle is pipeline.LifecycleLong (the default) or pipeline.LifecyclePerItem.
	Lifecycle string
	Config    map[string]any
	Vars      map[string]any
	// Env is the process's whole environment: the node's own is not inherited, so its secrets do not leak to
	// actions. MILLSTREAM_WORKDIR is added.
	Env []string
	// Lessons is an agent step's lessons, sent in hello; nil when it has none.
	Lessons json.RawMessage
}

// Mount is a host path a container sees at Target.
type Mount struct {
	Source   string
	Target   string
	ReadOnly bool
}

// Launcher starts the processes of one kind of action (spec section 6.4). The runtime around it is shared: the
// protocol, the pool, the timeouts and the process group, which the runtime sets on the command and kills.
type Launcher interface {
	// Command returns the command that runs spec, with workdir as the process's MILLSTREAM_WORKDIR. ctx bounds what
	// it does first, such as verifying an image's signature, never the command itself. A RuntimeError it returns is
	// the delivery's; any other error is a crash.
	Command(ctx context.Context, spec Spec, workdir string) (*osexec.Cmd, error)
	// Kill releases what outlives the process group once it is killed, such as a container. It is called only when
	// the process did not exit cleanly.
	Kill(spec Spec, workdir string)
}

// Starter is a Launcher that starts the action itself rather than as a command: the tests' in-process actions
// implement it. The runtime then uses the Proc's pipes and functions in place of a child process's.
type Starter interface {
	// Start starts the action for spec, with workdir as its MILLSTREAM_WORKDIR. ctx bounds the start, not the action.
	Start(ctx context.Context, spec Spec, workdir string) (*Proc, error)
}

// Proc is an action a Starter started.
type Proc struct {
	Stdin  io.WriteCloser
	Stdout io.ReadCloser
	Stderr io.ReadCloser
	// Wait blocks until the action has ended, once Stdout and Stderr are drained, and returns its exit error.
	Wait func() error
	// Kill ends the action. The runtime calls it once, then closes its ends of the pipes.
	Kill func()
}

// LookPath finds an executable named name in the directories of path, a PATH value: the first regular file with an
// execute bit. ok is false when there is none.
func LookPath(name, path string) (string, bool) {
	for _, dir := range filepath.SplitList(path) {
		if dir == "" {
			continue
		}
		p := filepath.Join(dir, name)
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0 {
			return p, true
		}
	}
	return "", false
}

// ExecLauncher runs exec actions as child processes of the node, in their action directory.
type ExecLauncher struct{}

// Command implements Launcher.
func (ExecLauncher) Command(_ context.Context, spec Spec, workdir string) (*osexec.Cmd, error) {
	if len(spec.Command) == 0 {
		return nil, fmt.Errorf("action %s has no command", spec.Action)
	}
	prog := spec.Command[0]
	if prog == SelfCommand { // the running binary (spec section 6.2): the improve package's actions are its own
		self, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("action %s runs %s, the running binary: %w", spec.Action, SelfCommand, err)
		}
		prog = self
	}
	// #nosec G204 -- the command comes from the operator's package manifest: running it is the runtime's job.
	cmd := osexec.Command(prog, spec.Command[1:]...)
	cmd.Dir = spec.Dir
	if cmd.Dir == "" { // an action without a directory, a stock action, runs in its working directory
		cmd.Dir = workdir
	}
	cmd.Env = append(append(make([]string, 0, len(spec.Env)+1), spec.Env...), "MILLSTREAM_WORKDIR="+workdir)
	return cmd, nil
}

// SelfCommand is the program name an exec action's command gives the running millstream binary, whatever PATH
// holds: the improve package's actions are the binary's improve-action subcommand.
const SelfCommand = "millstream"

// Kill implements Launcher: the process group was everything.
func (ExecLauncher) Kill(Spec, string) {}

// Options tune processes. Zero values take the defaults.
type Options struct {
	// Launchers start the processes of each kind; exec actions default to ExecLauncher. A kind without one fails
	// its deliveries, permanently, and so does a kind mapped to nil: exec on a remote node started without
	// --allow-exec.
	Launchers map[string]Launcher
	// Logger receives stderr lines written before the first delivery; nil discards them.
	Logger *slog.Logger
	// WorkRoot is where each process's working directory is created (0700, removed when the process ends); empty
	// means the system's temporary directory. A remote node points it at a tmpfs, so that what a delivery writes,
	// secrets included, never reaches a disk (spec section 5.10).
	WorkRoot        string
	ReadyTimeout    time.Duration
	ShutdownTimeout time.Duration
	// maxLine replaces protocol.MaxLine as the longest line written to the process: tests refuse an oversized item at
	// a small size. Zero is MaxLine.
	maxLine int
}

func (o Options) withDefaults() Options {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.ReadyTimeout <= 0 {
		o.ReadyTimeout = DefaultReadyTimeout
	}
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = DefaultShutdownTimeout
	}
	if o.maxLine <= 0 {
		o.maxLine = protocol.MaxLine
	}
	return o
}

// launcher returns the launcher of kind.
func (o Options) launcher(kind string) (Launcher, bool) {
	if kind == "" {
		kind = pipeline.KindExec
	}
	if l, ok := o.Launchers[kind]; ok {
		return l, l != nil
	}
	if kind == pipeline.KindExec {
		return ExecLauncher{}, true
	}
	return nil, false
}

// Delivery is one item to hand to a process.
type Delivery struct {
	// Item is the message sent; its Artifacts are set from Inputs once they are placed.
	Item protocol.Item
	// Inputs are the item's artifacts, placed under in/ in the working directory before the item is sent.
	Inputs []store.ArtifactRef
	// Artifacts moves input and output artifacts; nil fails a delivery that has any.
	Artifacts Artifacts
	// Timeout bounds the delivery from the item to done or error; zero means no bound.
	Timeout time.Duration
	// Log carries the delivery's keys (pipeline, runId, step, itemId, deliveryId, attempt, node): the process's
	// stderr lines are re-emitted through it from this delivery until the next. Nil uses the process's logger.
	Log *slog.Logger
}

// Result is what a delivery produced. Outputs are set only when the action answered done, with the artifacts they
// name already in the artifact store; Err only when it answered error or abstain. Artifacts are the attempt's own, named by its
// done or error, already in the artifact store.
type Result struct {
	Outputs   []store.Output
	Metrics   []protocol.Metric
	Err       *ActionError
	Artifacts []store.ArtifactRef
}

// ActionError is an action's own error message, or, with Abstain, its abstain message and reason (spec section
// 6.3): the delivery goes to the step's fallback action.
type ActionError struct {
	Message   string
	Retryable bool
	Abstain   bool
}

// Process is a running action process. It serves one delivery at a time: Deliver must not be called concurrently.
type Process struct {
	spec     Spec
	opts     Options
	launcher Launcher
	stdin    io.WriteCloser
	stdout   io.ReadCloser
	stderr   io.ReadCloser
	w        *protocol.Writer
	workdir  string
	// terminate kills the process (its whole group) or ends a Starter's action.
	terminate func()

	// msgs carries stdout's messages; it is closed when stdout ends, after readErr is set.
	msgs    chan protocol.Message
	readErr error
	// dead is closed when the process is killed; exited when Wait has returned, waitErr then set.
	dead     chan struct{}
	killOnce sync.Once
	exited   chan struct{}
	waitErr  error

	logMu sync.Mutex
	log   *slog.Logger // the latest delivery's logger, else opts.Logger

	prev string // the delivery answered last, whose late metrics are ignored
}

// Start spawns the process, sends hello and waits for ready. ctx bounds only the launch and the handshake: the process outlives
// it. On failure the process is gone and the error is a RuntimeError.
func Start(ctx context.Context, spec Spec, opts Options) (*Process, error) {
	opts = opts.withDefaults()
	launcher, ok := opts.launcher(spec.Kind)
	if !ok {
		return nil, &RuntimeError{Class: ClassCrash, Permanent: true,
			Err: fmt.Errorf("action %s is of kind %s: this node has no runtime for it", spec.Action, spec.Kind)}
	}
	workdir, err := os.MkdirTemp(opts.WorkRoot, "millstream-work-")
	if err != nil {
		return nil, runtimeErr(ClassCrash, "create workdir: %w", err)
	}
	p := &Process{
		spec: spec, opts: opts, launcher: launcher, workdir: workdir, log: opts.Logger,
		msgs: make(chan protocol.Message), dead: make(chan struct{}), exited: make(chan struct{}),
	}
	if err := p.spawn(ctx); err != nil {
		_ = os.RemoveAll(workdir)
		return nil, err
	}
	if err := p.handshake(ctx); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

func (p *Process) spawn(ctx context.Context) error {
	proc, err := Launch(ctx, p.launcher, p.spec, p.workdir)
	if err != nil {
		if re, ok := errors.AsType[*RuntimeError](err); ok {
			return re
		}
		return runtimeErr(ClassCrash, "%w", err)
	}
	p.stdin, p.stdout, p.stderr, p.terminate = proc.Stdin, proc.Stdout, proc.Stderr, proc.Kill
	p.w = protocol.NewWriterLimit(p.stdin, p.opts.maxLine)
	var readers sync.WaitGroup
	readers.Go(p.readStdout)
	readers.Go(p.relayStderr)
	go func() {
		// Wait only once both pipes are drained, so the last lines are not lost.
		readers.Wait()
		p.waitErr = proc.Wait()
		close(p.exited)
	}()
	return nil
}

// Launch starts the action for spec with l, with workdir as its MILLSTREAM_WORKDIR: a Starter starts it itself;
// otherwise l's command runs in a process group of its own, with its pipes, and Kill kills the whole group (what
// the launcher started outside it, a container, is left to l.Kill). Wait must be called once both Stdout and
// Stderr are drained. ctx bounds the start, not the action.
func Launch(ctx context.Context, l Launcher, spec Spec, workdir string) (*Proc, error) {
	if starter, ok := l.(Starter); ok {
		return starter.Start(ctx, spec, workdir)
	}
	cmd, err := l.Command(ctx, spec, workdir)
	if err != nil {
		return nil, err
	}
	SetProcessGroup(cmd) // so kill reaches the children the action starts
	proc := &Proc{Wait: cmd.Wait, Kill: func() { KillProcessGroup(cmd.Process) }}
	if proc.Stdin, err = cmd.StdinPipe(); err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	if proc.Stdout, err = cmd.StdoutPipe(); err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	if proc.Stderr, err = cmd.StderrPipe(); err != nil {
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", cmd.Path, err)
	}
	return proc, nil
}

func (p *Process) readStdout() {
	defer close(p.msgs)
	r := protocol.NewReader(p.stdout)
	for {
		m, err := r.Read()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				p.readErr = err
			}
			return
		}
		select {
		case p.msgs <- m:
		case <-p.dead:
			return
		}
	}
}

func (p *Process) handshake(ctx context.Context) error {
	hello := protocol.Hello{
		Protocol: protocol.Version, Action: p.spec.Action, Version: p.spec.Version,
		Config: p.spec.Config, Vars: p.spec.Vars, Lessons: p.spec.Lessons,
	}
	// The ready timeout and ctx bound the whole handshake, the hello write included: a process that never reads
	// stdin must not block it on a full pipe. Killing the process closes stdin and unblocks the write.
	hctx, cancel := context.WithTimeoutCause(ctx, p.opts.ReadyTimeout, errReadyTimeout)
	defer cancel()
	stop := context.AfterFunc(hctx, p.kill)
	defer stop()
	if err := p.w.Write(hello); err != nil {
		if hctx.Err() != nil {
			return p.handshakeErr(hctx)
		}
		p.kill()
		return p.exitErr(ctx, "send hello: %w", err)
	}
	select {
	case m, ok := <-p.msgs:
		if !ok {
			if hctx.Err() != nil { // killed for the timeout or ctx: that is the cause, not the exit
				return p.handshakeErr(hctx)
			}
			return p.exitErr(ctx, "exited before ready")
		}
		if _, ready := m.(protocol.Ready); !ready {
			p.kill()
			return runtimeErr(ClassProtocol, "%w: %s before ready", protocol.ErrProtocol, m.Type())
		}
		return nil
	case <-hctx.Done():
		return p.handshakeErr(hctx)
	}
}

// errReadyTimeout and errDeliveryTimeout are the causes of a handshake or delivery context ending at its timeout.
var (
	errReadyTimeout    = errors.New("ready timeout")
	errDeliveryTimeout = errors.New("delivery timeout")
)

// handshakeErr explains a handshake whose context ended; the process is killed.
func (p *Process) handshakeErr(hctx context.Context) error {
	p.kill()
	if errors.Is(context.Cause(hctx), errReadyTimeout) {
		return runtimeErr(ClassTimeout, "no ready within %s", p.opts.ReadyTimeout)
	}
	return fmt.Errorf("await ready: %w", hctx.Err())
}

// Deliver places the delivery's input artifacts, hands the process the item and collects its answer; on done it
// moves the artifacts the outputs name to the artifact store before returning. A RuntimeError means the process is
// gone unless Alive says otherwise: an item too large for a protocol line is refused before anything is written, and
// an artifact that cannot be moved fails the delivery alone. A cancelled ctx kills the process and returns ctx's
// error. Outputs are returned only on done, so a failed delivery publishes nothing.
func (p *Process) Deliver(ctx context.Context, d Delivery) (Result, error) {
	id := d.Item.Delivery
	if err := p.drainIdle(ctx); err != nil {
		return Result{}, err
	}
	if p.prev == id { // another attempt of that delivery: from here on its metrics are this attempt's
		p.prev = ""
	}
	if err := clearDir(p.workdir); err != nil {
		p.kill()
		return Result{}, runtimeErr(ClassCrash, "clear workdir: %w", err)
	}
	if err := p.materialise(ctx, &d); err != nil {
		return Result{}, err
	}
	// The logger stays until the next delivery: stderr and stdout are separate pipes, so a line written just
	// before done may be relayed after it.
	if d.Log != nil {
		p.setLog(d.Log)
	} else {
		p.setLog(p.opts.Logger)
	}
	// ctx and the timeout bound the whole delivery, the item write included: a process that stops reading stdin
	// must not block it on a full pipe. Killing the process closes stdin and unblocks the write.
	dctx, cancel := ctx, context.CancelFunc(func() {})
	if d.Timeout > 0 {
		dctx, cancel = context.WithTimeoutCause(ctx, d.Timeout, errDeliveryTimeout)
	}
	defer cancel()
	stop := context.AfterFunc(dctx, p.kill)
	defer stop()
	if err := p.w.Write(d.Item); err != nil {
		switch {
		case errors.Is(err, protocol.ErrProtocol): // refused whole: nothing was written
			return Result{}, &RuntimeError{Class: ClassProtocol, Permanent: true, Err: fmt.Errorf("item %s: %w", id, err)}
		case dctx.Err() != nil:
			return Result{}, p.deliveryErr(dctx, d)
		}
		p.kill()
		return Result{}, p.exitErr(ctx, "send item %s: %w", id, err)
	}
	var res Result
	// The artifacts each output named, then those of the attempt, named by done or error: moved once the delivery is
	// answered.
	var emitted [][]protocol.Artifact
	var attempt []protocol.Artifact
	for {
		select {
		case <-dctx.Done():
			return Result{}, p.deliveryErr(dctx, d)
		case m, ok := <-p.msgs:
			if !ok {
				if dctx.Err() != nil { // killed for the context: its end is the cause, not the exit
					return Result{}, p.deliveryErr(dctx, d)
				}
				return Result{}, p.exitErr(ctx, "exited during delivery %s", id)
			}
			if p.lateMetric(m) {
				continue
			}
			done, err := collect(&res, &emitted, &attempt, id, m)
			if err != nil {
				p.kill()
				return Result{}, runtimeErr(ClassProtocol, "delivery %s: %w", id, err)
			}
			if !done {
				continue
			}
			p.prev = id
			stop() // the action has answered: moving its files is no longer its time to spend
			if err := p.upload(ctx, d, &res, emitted, attempt); err != nil {
				return Result{}, err
			}
			return res, nil
		}
	}
}

// deliveryErr explains a delivery whose context ended; the process is killed.
func (p *Process) deliveryErr(dctx context.Context, d Delivery) error {
	p.kill()
	if errors.Is(context.Cause(dctx), errDeliveryTimeout) {
		return runtimeErr(ClassTimeout, "delivery %s: no answer within %s", d.Item.Delivery, d.Timeout)
	}
	return fmt.Errorf("delivery %s: %w", d.Item.Delivery, dctx.Err())
}

// drainIdle reads what the process wrote since its last delivery. A late metric of that delivery is ignored; any
// other message between deliveries is a protocol violation, and the process is killed.
func (p *Process) drainIdle(ctx context.Context) error {
	for {
		select {
		case m, ok := <-p.msgs:
			if !ok {
				return p.exitErr(ctx, "exited while idle")
			}
			if p.lateMetric(m) {
				continue
			}
			p.kill()
			return runtimeErr(ClassProtocol, "%w: %s while idle", protocol.ErrProtocol, m.Type())
		default:
			return nil
		}
	}
}

// lateMetric reports whether m is a metric for the delivery answered last, sent after its done or error. Metrics
// are informative and an SDK may flush one late, so it is logged at debug level and dropped rather than killing a
// healthy process.
func (p *Process) lateMetric(m protocol.Message) bool {
	mt, ok := m.(protocol.Metric)
	if !ok || p.prev == "" || mt.Delivery != p.prev {
		return false
	}
	p.logger().Debug("late metric ignored", "metric", mt.Name, "deliveryId", mt.Delivery)
	return true
}

// collect adds m to res, an emit's artifacts to emitted and those of done or error to attempt, and reports whether m
// ended the delivery.
func collect(res *Result, emitted *[][]protocol.Artifact, attempt *[]protocol.Artifact, id string,
	m protocol.Message,
) (bool, error) {
	var got string
	switch m := m.(type) {
	case protocol.Emit:
		got = m.Delivery
		res.Outputs = append(res.Outputs, store.Output{Key: m.Key, Payload: m.Payload})
		*emitted = append(*emitted, m.Artifacts)
	case protocol.Metric:
		got = m.Delivery
		res.Metrics = append(res.Metrics, m)
	case protocol.Done:
		got = m.Delivery
		*attempt = m.Artifacts
	case protocol.Error:
		got = m.Delivery
		res.Outputs, *emitted, *attempt = nil, nil, m.Artifacts
		res.Err = &ActionError{Message: m.Message, Retryable: m.Retryable}
	case protocol.Abstain:
		got = m.Delivery
		res.Outputs, *emitted, *attempt = nil, nil, m.Artifacts
		res.Err = &ActionError{Message: m.Reason, Abstain: true}
	default:
		return false, fmt.Errorf("%w: unexpected %s message", protocol.ErrProtocol, m.Type())
	}
	if got != id {
		return false, fmt.Errorf("%w: %s message for delivery %q", protocol.ErrProtocol, m.Type(), got)
	}
	switch m.(type) {
	case protocol.Done, protocol.Error, protocol.Abstain:
		return true, nil
	}
	return false, nil
}

// exitGrace is how long exitErr waits for an exiting process's status.
const exitGrace = time.Second

// exitErr explains why stdout ended: a protocol violation the reader hit, or the process's exit status, waited for
// up to exitGrace. The process is killed either way.
func (p *Process) exitErr(ctx context.Context, format string, args ...any) error {
	cause := fmt.Errorf(format, args...)
	if errors.Is(p.readErrIfDone(), protocol.ErrProtocol) {
		p.kill()
		return &RuntimeError{Class: ClassProtocol, Err: fmt.Errorf("%w: %w", cause, p.readErr)}
	}
	grace := time.NewTimer(exitGrace)
	defer grace.Stop()
	select {
	case <-p.exited:
	case <-grace.C:
	case <-ctx.Done():
	}
	p.kill()
	select {
	case <-p.exited:
		if p.waitErr != nil {
			return &RuntimeError{Class: ClassCrash, Err: fmt.Errorf("%w: %w", cause, p.waitErr)}
		}
	default:
	}
	return &RuntimeError{Class: ClassCrash, Err: cause}
}

// readErrIfDone returns the reader's error once stdout has ended, nil while it still runs.
func (p *Process) readErrIfDone() error {
	select {
	case _, ok := <-p.msgs:
		if !ok {
			return p.readErr
		}
	default:
	}
	return nil
}

// Alive reports whether the process can take another delivery.
func (p *Process) Alive() bool {
	select {
	case <-p.dead:
		return false
	case <-p.exited:
		return false
	default:
		return true
	}
}

// Close sends shutdown, waits for the process to exit, kills it after the shutdown timeout, and removes its
// working directory. It returns an error only when the process had to be killed.
func (p *Process) Close() error {
	var err error
	if p.Alive() && !p.shutdown() {
		err = fmt.Errorf("action %s: killed after not exiting within %s", p.spec.Action, p.opts.ShutdownTimeout)
	}
	p.kill()
	<-p.exited
	if rmErr := os.RemoveAll(p.workdir); rmErr != nil && err == nil {
		err = fmt.Errorf("remove workdir: %w", rmErr)
	}
	return err
}

// shutdown asks the process to exit and reports whether it did within the shutdown timeout. The timeout bounds the
// write too, a process that stopped reading stdin would block it on a full pipe: at the timeout the process is
// killed, which closes stdin.
func (p *Process) shutdown() bool {
	killer := time.AfterFunc(p.opts.ShutdownTimeout, p.kill)
	_ = p.w.Write(protocol.Shutdown{})
	_ = p.stdin.Close()
	msgs := p.msgs
	for {
		select {
		case _, ok := <-msgs: // dropped: nothing may follow shutdown, and the process is going anyway
			if !ok {
				msgs = nil
			}
		case <-p.exited:
			return killer.Stop() // false when the timeout killed it
		}
	}
}

// kill ends the process and every process of its group with SIGKILL, has the launcher release what outlives them
// unless the process had exited cleanly, and closes its pipes, so readers return even if a grandchild that escaped
// the group holds them open.
func (p *Process) kill() {
	p.killOnce.Do(func() {
		close(p.dead)
		p.terminate()
		if !p.exitedCleanly() {
			p.launcher.Kill(p.spec, p.workdir)
		}
		_ = p.stdin.Close()
		_ = p.stdout.Close()
		_ = p.stderr.Close()
	})
}

// exitedCleanly reports whether the process has exited with status 0.
func (p *Process) exitedCleanly() bool {
	select {
	case <-p.exited:
		return p.waitErr == nil
	default:
		return false
	}
}

func (p *Process) setLog(l *slog.Logger) {
	p.logMu.Lock()
	p.log = l
	p.logMu.Unlock()
}

func (p *Process) logger() *slog.Logger {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return p.log
}

// clearDir empties dir, so each delivery starts with a clean working directory.
func clearDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}
