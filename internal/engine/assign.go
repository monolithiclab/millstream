package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/monolithiclab/millstream/internal/expr"
	"github.com/monolithiclab/millstream/internal/ids"
	"github.com/monolithiclab/millstream/internal/node"
	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/protocol"
	"github.com/monolithiclab/millstream/internal/redact"
	"github.com/monolithiclab/millstream/internal/runtime/exec"
	"github.com/monolithiclab/millstream/internal/schema"
	"github.com/monolithiclab/millstream/internal/store"
)

// Error classes of deliveries the engine fails at dispatch.
const (
	// ClassUnsupported: the step's action is a builtin a resolver handed to a node, a kind this build cannot run, or
	// it needs a runtime this machine lacks. Never retried.
	ClassUnsupported = "unsupported"
	// ClassConfig: the step's config does not interpolate, a secret is unset, the action does not resolve, or an
	// agent step under a budget sets no maxCostUsd. Never retried (spec section 5.5).
	ClassConfig = node.ClassConfig
	// ClassInputSchema: the item's payload does not match the action's input schema (spec section 5.5). Never
	// retried, and no process is started.
	ClassInputSchema = "inputSchema"
	// ClassEngine: the engine could not prepare the delivery (its revision's package is not loaded, a store read
	// failed). Retried.
	ClassEngine = "engine"
	// ClassSandbox: an agent step has no container sandbox to run in and the environment file does not allow it to
	// run without one (spec section 7.3). Never retried.
	ClassSandbox = node.ClassSandbox
)

// AgentBinaryPath is where a sandbox container sees the millstream binary that runs the agent adapter.
const AgentBinaryPath = node.AgentBinaryPath

// dispatchError is why a lease could not become an assignment.
type dispatchError struct {
	class     string
	retryable bool
	err       error
}

func (e *dispatchError) Error() string { return e.err.Error() }

func dispatchErr(class string, retryable bool, format string, args ...any) error {
	return &dispatchError{class: class, retryable: retryable, err: fmt.Errorf(format, args...)}
}

// actionKey identifies a resolved action: the package it belongs to and the step's reference.
type actionKey struct{ hash, ref string }

// resolvedAction is an action reference resolved against a package, or the dispatch error it resolves to.
type resolvedAction struct {
	a             *pipeline.Action
	dir           string // the action directory on disk
	pkgDir        string // the package directory on disk
	digest        string
	input, config *schema.Schema // the action's schemas, nil when it declares none
	err           error
}

// assign resolves a lease into what a node runs: the action process of the run's revision, the step's config
// interpolated over the run's vars, run and the secrets read now, and the item message.
func (e *Engine) assign(ctx context.Context, owner string, l store.Lease) (node.Assignment, error) {
	rev, err := e.revision(ctx, l.Revision)
	if err != nil {
		return node.Assignment{}, dispatchErr(ClassEngine, true, "revision %d: %w", l.Revision, err)
	}
	step, ok := rev.p.Steps[l.Step]
	if !ok {
		return node.Assignment{}, dispatchErr(ClassConfig, false, "step %s is not in revision %d", l.Step, l.Revision)
	}
	ref := step.Action
	if l.Fallback { // the primary abstained or failed, or an audit (spec section 11.5)
		if step.Fallback == nil {
			return node.Assignment{}, dispatchErr(ClassConfig, false, "step %s has no fallback in revision %d", l.Step,
				l.Revision)
		}
		ref = step.Fallback.Action
	}
	act := e.action(rev, ref)
	if act.err != nil {
		return node.Assignment{}, act.err
	}
	// Placement is the active revision's: an older one's action, whose placement may differ, is checked here.
	if act.a.Signature != nil && !e.offers(owner, node.RuntimeSigned) {
		return node.Assignment{}, dispatchErr(ClassUnsupported, true, "node %s does not verify signatures, and %s must "+
			"carry one: upgrade the node", owner, ref)
	}
	if err := pipeline.BudgetMaxCost(rev.p.Budget, l.Step, act.a); err != nil { // check refuses it; never run it
		return node.Assignment{}, dispatchErr(ClassConfig, false, "%w", err)
	}
	if err := validateJSON(act.input, l.Item.Payload); err != nil {
		return node.Assignment{}, dispatchErr(ClassInputSchema, false, "item %s does not match the input schema of %s: %w",
			l.Item.ID, ref, err)
	}
	run, err := e.st.Run(ctx, l.Pipeline, l.RunID)
	if err != nil {
		return node.Assignment{}, dispatchErr(ClassEngine, true, "read run %s: %w", l.RunID, err)
	}
	// An unset secret is left out: the delivery fails on it only when its config reads it, and an agent's adapter
	// when its harness needs the key (a replay does not).
	secrets := map[string]string{}
	var unset []error
	lookup := e.secrets(rev.p.Name)
	for _, name := range rev.p.Secrets {
		v, err := lookup(name)
		if errors.Is(err, pipeline.ErrSecretUnset) {
			unset = append(unset, err)
			continue
		}
		if err != nil {
			return node.Assignment{}, dispatchErr(ClassConfig, false, "%w", err)
		}
		secrets[name] = v
	}
	red := redact.New(secrets)
	e.setRedactor(l.Ref(), red)
	runInfo := expr.Run{ID: run.ID, Trigger: run.Trigger, StartedAt: run.StartedAt, Revision: rev.hash}
	config, err := expr.Interpolate(step.Config, expr.InterpCtx{Vars: run.Vars, Run: runInfo, Secrets: secrets})
	if err != nil {
		return node.Assignment{}, dispatchErr(ClassConfig, false, "interpolate config of step %s: %w", l.Step,
			errors.Join(append([]error{err}, unset...)...))
	}
	if act.config != nil {
		// Validation sees JSON values, as the action will: the round trip turns Go types (time.Time) into them.
		raw, err := json.Marshal(config)
		if err == nil {
			err = validateJSON(act.config, raw)
		}
		if err != nil {
			return node.Assignment{}, dispatchErr(ClassConfig, false,
				"config of step %s does not match the config schema of %s: %w", l.Step, ref, err)
		}
	}
	launch := node.Launch{
		Kind: act.a.Kind, Action: act.a.Name, Version: act.a.Version, Digest: act.digest, PackageHash: rev.hash,
		Ref: ref, Lifecycle: act.a.Lifecycle, Config: config, Vars: run.Vars,
	}
	switch act.a.Kind {
	case pipeline.KindContainer:
		launch.Command, launch.Network = slices.Clone(act.a.Command), act.a.Network
		launch.Image, launch.Signature = act.a.Pin, act.a.Signature
	case pipeline.KindAgent:
		if launch.Lessons, err = e.lessons(rev, l.Step, step); err != nil {
			return node.Assignment{}, err
		}
		launch.Network = len(act.a.Agent.Network) > 0
		// The model's tools share the adapter's container and can read its environment: it gets no secret but the
		// harness's key and those the config shows it anyway.
		reads := expr.ReadsSecret(step.Config)
		launch.Agent = &node.AgentLaunch{Secrets: slices.DeleteFunc(slices.Clone(rev.p.Secrets), func(name string) bool {
			return name != act.a.Agent.APIKeySecret && !reads(name)
		})}
		if price, ok := e.opts.Agents.Prices[act.a.Agent.Model]; ok {
			launch.Agent.PriceIn, launch.Agent.PriceOut = &price.InPerMtok, &price.OutPerMtok
		}
	}
	// The process spec is built where the delivery runs: here for the engine's own node, on a remote node from the
	// launch, against its own package cache, environment and sandbox.
	var spec exec.Spec
	if !e.remote(owner) {
		if spec, err = launch.Spec(node.Host{
			Action: func(string) (*pipeline.Action, string, error) { return act.a, act.pkgDir, nil },
			Env:    e.opts.Env, Agents: e.opts.Agents.Agents, Log: e.leaseLog(l),
		}, secrets); err != nil {
			var le *node.LaunchError
			if errors.As(err, &le) {
				return node.Assignment{}, &dispatchError{class: le.Class, retryable: le.Retryable, err: le.Err}
			}
			return node.Assignment{}, err
		}
	}
	return node.Assignment{
		Lease:   l,
		Launch:  launch,
		Secrets: secrets,
		Spec:    spec,
		ItemMsg: protocol.Item{
			Delivery: l.DeliveryID, ID: l.Item.ID, Key: l.Item.Key, Payload: l.Item.Payload,
			Artifacts: []protocol.Artifact{},
			Run: protocol.Run{
				ID: run.ID, Trigger: run.Trigger, StartedAt: run.StartedAt, Revision: rev.hash,
			},
			Attempt:        l.Attempt,
			IdempotencyKey: ids.Idempotency(l.Step, l.Item.ID, l.Generation),
			Audit:          l.Audit,
		},
		Timeout: step.Timeout,
		Redact:  red,
	}, nil
}

// setRedactor records the redactor of a delivery in flight, so its failure messages and logs are redacted in the
// engine too, whatever the node did.
func (e *Engine) setRedactor(ref store.LeaseRef, r *redact.Redactor) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if f, ok := e.inflight[ref.Key()]; ok && f.token == ref.FencingToken {
		f.redact = r
		e.inflight[ref.Key()] = f
	}
}

// action resolves a step's action reference against its revision's package, once per package and reference.
func (e *Engine) action(rev *revision, ref string) *resolvedAction {
	k := actionKey{rev.hash, ref}
	e.mu.Lock()
	defer e.mu.Unlock()
	if ra := e.actions[k]; ra != nil {
		return ra
	}
	pkg := e.packages[rev.hash]
	if pkg == nil {
		// Not cached: the package may be applied later.
		return &resolvedAction{err: dispatchErr(ClassEngine, true,
			"the package of revision %d (%s) is not loaded in this engine: run it with that package", rev.id, rev.hash)}
	}
	ra := resolve(e.opts.Resolver, pkg, ref)
	e.actions[k] = ra
	return ra
}

func resolve(r pipeline.ActionResolver, pkg *pipeline.Package, ref string) *resolvedAction {
	a, err := r.Resolve(pkg, ref)
	switch {
	case errors.Is(err, pipeline.ErrUnavailable):
		return &resolvedAction{err: dispatchErr(ClassUnsupported, false, "%w", err)}
	case err != nil:
		return &resolvedAction{err: dispatchErr(ClassConfig, false, "%w", err)}
	case a.Builtin: // runBuiltin runs builtins before assign is reached; a resolver may still return one
		return &resolvedAction{err: dispatchErr(ClassUnsupported, false,
			"the %s builtin runs in the engine, never on a node", a.Name)}
	case a.Kind != pipeline.KindExec && a.Kind != pipeline.KindContainer && a.Kind != pipeline.KindAgent:
		return &resolvedAction{err: dispatchErr(ClassUnsupported, false,
			"action %s is of kind %s: this build runs exec, container and agent actions only", ref, a.Kind)}
	}
	ra := &resolvedAction{a: a, dir: a.DirOn(pkg.Dir), pkgDir: pkg.Dir,
		digest: a.ContentDigest(pkg)}
	if a.Kind == pipeline.KindContainer {
		ra.digest = a.ImageDigest // the image is the action's content
	}
	for _, sc := range []struct {
		doc []byte
		dst **schema.Schema
	}{{a.Input, &ra.input}, {a.Config, &ra.config}} {
		if sc.doc == nil {
			continue
		}
		s, err := schema.Compile(sc.doc)
		if err != nil {
			return &resolvedAction{err: dispatchErr(ClassConfig, false, "action %s: %w", ref, err)}
		}
		*sc.dst = s
	}
	return ra
}

// validateJSON validates a JSON document against s; a nil s accepts anything.
func validateJSON(s *schema.Schema, doc []byte) error {
	if s == nil {
		return nil
	}
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		return err
	}
	return s.Validate(v)
}

// lessonsEntry is a step's lessons as hello carries them, or the dispatch error they resolve to.
type lessonsEntry struct {
	raw json.RawMessage
	err error
}

// lessons reads the lessons file of an agent step of rev from its package (spec section 11.4), as the JSON hello
// carries, once per package and step; nil when the step has none. A file that does not read is a config error, not
// retried. The action resolved, so the package is loaded.
func (e *Engine) lessons(rev *revision, name string, step pipeline.Step) (json.RawMessage, error) {
	k := actionKey{rev.hash, name}
	e.mu.Lock()
	defer e.mu.Unlock()
	if le, ok := e.lessonsC[k]; ok {
		return le.raw, le.err
	}
	var le lessonsEntry
	l, _, err := pipeline.StepLessons(e.packages[rev.hash], step)
	switch {
	case err != nil:
		le.err = dispatchErr(ClassConfig, false, "step %s: %w", name, err)
	case l != nil && !l.Empty():
		le.raw, _ = json.Marshal(l) // decoded from YAML: always encodes
	}
	e.lessonsC[k] = le
	return le.raw, le.err
}
