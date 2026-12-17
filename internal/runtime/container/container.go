// Package container is the container runtime (spec section 6.4): a Launcher that starts an action process as
// `docker run -i` (or Podman) so the exec runtime's process, pool, protocol, timeouts and process-group handling
// apply unchanged, and the image inspection the action resolver pins images with.
//
// A container gets what the protocol promises and nothing else: its delivery working directory, mounted at the same
// path, with MILLSTREAM_WORKDIR pointing at it; the variables the engine passes explicitly; a read-only root file
// system with a private /tmp; no capabilities; and no network unless the action's manifest declares some. It runs as
// the node's user, so the files it writes in the working directory remain the node's to read and remove. Images are
// never pulled at run time (--pull=never): they are pinned by digest in the lock file and present on the node.
//
// The runtime CLI is started with its own environment (Runtime.Env), never the action's: DOCKER_HOST and the like
// reach the CLI, not the container. Killing a process kills the CLI's process group and removes the container by
// name, since a killed client leaves its container running.
package container

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/runtime/exec"
)

// cliEnv are the variables of the node's environment the runtime CLI receives.
var cliEnv = []string{"PATH", "HOME", "TMPDIR", "DOCKER_HOST", "DOCKER_CONFIG", "DOCKER_CONTEXT", "DOCKER_CERT_PATH",
	"DOCKER_TLS_VERIFY", "CONTAINER_HOST", "CONTAINERS_CONF", "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME"}

// removeTimeout bounds the removal of a killed process's container.
const removeTimeout = 15 * time.Second

// Runtime is a container runtime's CLI.
type Runtime struct {
	// Name is pipeline.RuntimeDocker or pipeline.RuntimePodman: their command lines differ slightly.
	Name string
	// Bin is the CLI's path.
	Bin string
	// Env is the CLI's whole environment.
	Env []string
	// User is the --user of containers, uid:gid; empty runs them as the image's user.
	User string
	// cli runs the CLI's invocations; nil runs them as processes. Tests set it to a fake CLI that runs in-process
	// (containertest.Fake), so they start no process.
	cli runner
}

// runner runs a CLI invocation as cmd describes it (arguments, environment, output writers) and waits for it.
type runner interface {
	Run(cmd *osexec.Cmd) error
}

// Find locates the runtime's CLI on the PATH that env resolves, with the CLI's environment taken from env. ok is
// false when the CLI is not installed.
func Find(name string, env func(string) (string, bool)) (Runtime, bool) {
	rt := Runtime{Name: name, User: nodeUser(), Env: envOf(env, cliEnv)}
	path, _ := env("PATH")
	var ok bool
	rt.Bin, ok = exec.LookPath(name, path)
	return rt, ok
}

// envOf returns the variables keys of env that are set.
func envOf(env func(string) (string, bool), keys []string) []string {
	var out []string
	for _, k := range keys {
		if v, ok := env(k); ok {
			out = append(out, k+"="+v)
		}
	}
	return out
}

// nodeUser is uid:gid of the node, or empty where there are no such ids.
func nodeUser() string {
	if os.Getuid() < 0 {
		return ""
	}
	return strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid())
}

// command returns the CLI invocation of args.
func (r Runtime) command(ctx context.Context, args ...string) *osexec.Cmd {
	cmd := osexec.CommandContext(ctx, r.Bin, args...) // #nosec G204 -- the runtime CLI with arguments we build
	cmd.Env = r.Env
	return cmd
}

// run runs the CLI invocation cmd and waits for it.
func (r Runtime) run(cmd *osexec.Cmd) error { return run(r.cli, cmd) }

// run runs cmd with cli, as a process when it is nil, and waits for it.
func run(cli runner, cmd *osexec.Cmd) error {
	if cli != nil {
		return cli.Run(cmd)
	}
	return cmd.Run()
}

// output runs the CLI and returns its standard output; a failure carries its standard error.
func (r Runtime) output(args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := r.command(ctx, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := r.run(cmd); err != nil {
		return nil, fmt.Errorf("%s %s: %w: %s", r.Name, strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// Launcher implements exec.Launcher for container actions.
type Launcher struct {
	Runtime Runtime
	// Cosign verifies the images of the actions that must carry a signature; without it they are refused.
	Cosign *Cosign
}

var _ exec.Launcher = Launcher{}

// Command implements exec.Launcher: docker run -i with the action's image and command, once the signature the action
// must carry is verified. Every action container starts here, whatever runs it, so none skips the verification.
func (l Launcher) Command(ctx context.Context, spec exec.Spec, workdir string) (*osexec.Cmd, error) {
	if spec.Image == "" {
		return nil, fmt.Errorf("action %s: no image", spec.Action)
	}
	if err := commaFree(spec.Mounts, workdir); err != nil {
		return nil, fmt.Errorf("action %s: %w", spec.Action, err)
	}
	if spec.Signature != nil {
		if l.Cosign == nil {
			return nil, signatureErr(true, "action %s must carry a signature, and nothing verifies it here", spec.Action)
		}
		if err := l.Cosign.Verify(ctx, spec.Image, *spec.Signature); err != nil {
			return nil, err
		}
	}
	cmd := l.Runtime.command(context.WithoutCancel(ctx), l.Args(spec, workdir)...)
	cmd.Env = l.Runtime.cliEnv(spec.Env)
	return cmd, nil
}

// Kill implements exec.Launcher: it removes the container, which outlives its killed client.
func (l Launcher) Kill(_ exec.Spec, workdir string) { l.Runtime.remove(Name(workdir)) }

// commaFree refuses a mount path holding a comma, --mount's separator.
func commaFree(mounts []exec.Mount, paths ...string) error {
	for _, m := range mounts {
		paths = append(paths, m.Source, m.Target)
	}
	for _, p := range paths {
		if strings.Contains(p, ",") {
			return fmt.Errorf("mount path %q holds a comma, which --mount cannot pass", p)
		}
	}
	return nil
}

// cliEnv is the CLI's environment with the values of the variables env passes by name (mountsAndEnv).
func (r Runtime) cliEnv(env []string) []string {
	out := slices.Clone(r.Env)
	for _, kv := range env {
		if k, _, _ := strings.Cut(kv, "="); !r.hasEnv(k) {
			out = append(out, kv)
		}
	}
	return out
}

// remove removes a container by name, as a killed or cancelled client leaves it running.
func (r Runtime) remove(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), removeTimeout)
	defer cancel()
	_ = r.run(r.command(ctx, "rm", "--force", name))
}

// Args are the CLI arguments that run spec with workdir.
func (l Launcher) Args(spec exec.Spec, workdir string) []string {
	args := append([]string{"run", "--interactive"}, hardened(Name(workdir))...)
	args = append(args, "--mount", bindMount(workdir, workdir, false), "--workdir", workdir,
		"--env", "MILLSTREAM_WORKDIR="+workdir)
	args = append(args, l.Runtime.isolation(spec.Network)...)
	args = append(args, l.Runtime.mountsAndEnv(spec.Mounts, spec.Env)...)
	args = append(args, spec.Image)
	return append(args, spec.Command...)
}

// hardened are the flags every container gets: removed on exit, never pulled, a read-only root with a private
// /tmp, no capabilities and no new privileges.
func hardened(name string) []string {
	return []string{"--rm", "--pull=never", "--name", name, "--read-only", "--tmpfs", "/tmp", "--cap-drop", "ALL",
		"--security-opt", "no-new-privileges"}
}

// isolation are the flags of the network, none unless network, and of the user, the node's.
func (r Runtime) isolation(network bool) []string {
	var args []string
	if !network {
		args = append(args, "--network", "none")
	}
	switch {
	case r.Name == pipeline.RuntimePodman && r.User != "" && !strings.HasPrefix(r.User, "0:"):
		args = append(args, "--userns", "keep-id") // rootless Podman maps the node's user into the container
	case r.User != "":
		args = append(args, "--user", r.User)
	}
	return args
}

// mountsAndEnv are the flags of the mounts and the variables: a variable the CLI's own environment lacks is passed
// by name, its value reaching the container through the CLI's environment, never its arguments.
func (r Runtime) mountsAndEnv(mounts []exec.Mount, env []string) []string {
	var args []string
	for _, m := range mounts {
		args = append(args, "--mount", bindMount(m.Source, m.Target, m.ReadOnly))
	}
	for _, kv := range env {
		if k, _, _ := strings.Cut(kv, "="); !r.hasEnv(k) {
			kv = k
		}
		args = append(args, "--env", kv)
	}
	return args
}

// Job is a one-off container run, hardened as an action's container is: a sandbox build, a publish action.
type Job struct {
	// Name names the container, so a cancelled job's container can be removed; empty means a unique
	// millstream-job-<random> name.
	Name  string
	Image string
	// Entrypoint replaces the image's entrypoint when set.
	Entrypoint string
	Command    []string
	Mounts     []exec.Mount
	Workdir    string
	// Env is KEY=VALUE; the values travel in the CLI's environment, never its arguments.
	Env []string
	// Network gives the job the network; it has none otherwise.
	Network bool
}

// JobRunner runs jobs: a Runtime, or a test's fake.
type JobRunner interface {
	RunJob(ctx context.Context, j Job, stdout, stderr io.Writer) error
}

var _ JobRunner = Runtime{}

// JobArgs are the CLI arguments that run j.
func (r Runtime) JobArgs(j Job) []string {
	args := append(append([]string{"run"}, hardened(j.Name)...), r.isolation(j.Network)...)
	if j.Entrypoint != "" {
		args = append(args, "--entrypoint", j.Entrypoint)
	}
	if j.Workdir != "" {
		args = append(args, "--workdir", j.Workdir)
	}
	args = append(args, r.mountsAndEnv(j.Mounts, j.Env)...)
	args = append(args, j.Image)
	return append(args, j.Command...)
}

// RunJob runs j to its end, its output to stdout and stderr. A cancelled job's container is removed.
func (r Runtime) RunJob(ctx context.Context, j Job, stdout, stderr io.Writer) error {
	if err := commaFree(j.Mounts, j.Workdir); err != nil {
		return fmt.Errorf("job %s: %w", j.Name, err)
	}
	if j.Name == "" {
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		j.Name = "millstream-job-" + hex.EncodeToString(b)
	}
	cmd := r.command(ctx, r.JobArgs(j)...)
	cmd.Stdout, cmd.Stderr, cmd.Env = stdout, stderr, r.cliEnv(j.Env)
	err := r.run(cmd)
	if ctx.Err() != nil {
		r.remove(j.Name)
	}
	return err
}

// bindMount is a bind mount as --mount takes it: unlike --volume's src:dst:ro, a path may hold a colon (Command
// refuses one with a comma, --mount's separator). Unlike --volume, it never creates a missing source as the
// daemon's user: the container fails to start instead.
func bindMount(src, dst string, readOnly bool) string {
	m := "type=bind,src=" + src + ",dst=" + dst
	if readOnly {
		m += ",readonly"
	}
	return m
}

// hasEnv reports whether the CLI's own environment sets k. The action's variables the CLI does not have are passed
// by name, their values in the CLI's environment, so values such as secrets never appear on a command line; the
// others (HOME for an agent's sandbox) are passed inline, so the CLI keeps its own.
func (r Runtime) hasEnv(k string) bool {
	for _, kv := range r.Env {
		if strings.HasPrefix(kv, k+"=") {
			return true
		}
	}
	return false
}

// Name is the container name of the process whose working directory is workdir: unique per process, so a killed
// process's container can be found and removed.
func Name(workdir string) string { return "millstream-" + filepath.Base(workdir) }

// Images implements pipeline.Images over the runtime CLI.
type Images struct {
	Runtime Runtime
}

var _ pipeline.Images = Images{}

// Inspect implements pipeline.Images with image inspect.
func (i Images) Inspect(ref string) (pipeline.Image, error) {
	out, err := i.Runtime.output("image", "inspect", ref)
	if err != nil {
		return pipeline.Image{}, err
	}
	var imgs []struct {
		ID          string   `json:"Id"`
		RepoDigests []string `json:"RepoDigests"`
		Config      struct {
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
		Labels map[string]string `json:"Labels"` // Podman also has them at the top level
	}
	if err := json.Unmarshal(out, &imgs); err != nil {
		return pipeline.Image{}, fmt.Errorf("%s image inspect %s: %w", i.Runtime.Name, ref, err)
	}
	if len(imgs) != 1 {
		return pipeline.Image{}, fmt.Errorf("%s image inspect %s: %d images", i.Runtime.Name, ref, len(imgs))
	}
	img := imgs[0]
	id := img.ID
	if id == "" {
		return pipeline.Image{}, errors.New(i.Runtime.Name + " image inspect " + ref + ": no image id")
	}
	if !strings.HasPrefix(id, "sha256:") { // Podman prints the bare hex
		id = "sha256:" + id
	}
	labels := img.Config.Labels
	if labels == nil {
		labels = img.Labels
	}
	return pipeline.Image{ID: id, RepoDigests: img.RepoDigests, Labels: labels}, nil
}

// Tags implements pipeline.Images with image ls.
func (i Images) Tags(repo string) ([]string, error) {
	out, err := i.Runtime.output("image", "ls", "--format", "{{.Tag}}", repo)
	if err != nil {
		return nil, err
	}
	var tags []string
	for _, t := range strings.Fields(string(out)) {
		if t != "<none>" {
			tags = append(tags, t)
		}
	}
	return tags, nil
}
