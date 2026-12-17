//go:build e2e

package cli

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/monolithiclab/millstream/internal/engine"
	"github.com/monolithiclab/millstream/internal/nodeapi"
	"github.com/monolithiclab/millstream/internal/nodewire"
	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/runtime/container/containertest"
	"github.com/monolithiclab/millstream/internal/store"
	"github.com/monolithiclab/millstream/internal/testdir"
)

const (
	signedPipeline = `pipeline: signed
triggers: { go: { manual: {} } }
vars: { n: 1 }
steps:
  score: { action: lab/score@1, in: trigger.go, out: scored, retry: { maxAttempts: 1 }, config: { n: "${vars.n}" } }
  keep: { action: filter, in: scored, config: { expr: "true" } }
`
	signedEnvironment = `registries:
  lab: { repository: ghcr.io/lab/actions, identity: '^https://github\.com/lab/.*$', issuer: https://issuer.example }
`
	signedImage = "ghcr.io/lab/actions/score@" + scoreID
	signedPatch = `--- a/pipeline.yaml
+++ b/pipeline.yaml
@@ -3 +3 @@
-vars: { n: 1 }
+vars: { n: 2 }
`
)

// signedSetup is a package whose only action, from a registry, must carry a signature, with a fake docker that
// records the containers it runs and, unless cosign is empty, a fake cosign: the shell script cosign, after a line
// recording its arguments.
type signedSetup struct {
	pkg, envFile, bin string
	env               map[string]string
}

func newSignedSetup(t *testing.T, cosign string) signedSetup {
	t.Helper()
	s := signedSetup{pkg: testdir.New(t), bin: testdir.New(t)}
	s.envFile, s.env = filepath.Join(s.bin, "env.yaml"), map[string]string{"PATH": s.bin}
	if err := os.Mkdir(filepath.Join(s.pkg, "tests"), 0o700); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		filepath.Join(s.pkg, "pipeline.yaml"):      signedPipeline,
		filepath.Join(s.pkg, "tests", "case.yaml"): "name: case\nexpect: { scored: 0 }\n",
		s.envFile: signedEnvironment,
	}
	if cosign != "" {
		files[filepath.Join(s.bin, "cosign")] = "#!/bin/sh\necho \"$*\" >> '" + filepath.Join(s.bin, "verified") +
			"'\n" + cosign + "\n"
	}
	for name, body := range files {
		if err := os.WriteFile(name, []byte(body), 0o700); err != nil { // #nosec G306 -- cosign is a script
			t.Fatal(err)
		}
	}
	if _, err := containertest.Write(s.bin, "docker", map[string]containertest.Image{"ghcr.io/lab/actions/score:1.2.0": {
		ID: reportID, RepoDigests: []string{signedImage}, Labels: map[string]string{pipeline.ManifestLabel: scoreLabel}},
	}, map[string][]string{"ghcr.io/lab/actions/score": {"1.2.0"}}); err != nil {
		t.Fatal(err)
	}
	return s
}

// started is how many containers were started since the last call, and verified how many times cosign ran.
func (s signedSetup) started(t *testing.T) (containers, verified int) {
	t.Helper()
	for _, c := range containertest.Calls(s.bin) {
		if strings.HasPrefix(c, "run ") {
			containers++
		}
	}
	b, _ := os.ReadFile(filepath.Join(s.bin, "verified"))
	for _, f := range []string{"calls", "verified"} {
		_ = os.Remove(filepath.Join(s.bin, f))
	}
	return containers, strings.Count(string(b), signedImage)
}

const refusingCosign = "echo 'Error: no matching signatures' >&2\nexit 12"

// TestSignedActions: every way an action runs verifies a registry action's signature first. The container starts once
// cosign accepts (the fake docker then ends it, which fails the delivery), and never when cosign refuses or is missing.
func TestSignedActions(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, cosign, want string }{
		{"accepts", "exit 0", ""},
		{"refuses", refusingCosign, "no matching signatures"},
		{"missing", "", "cosign is not on this node's PATH"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := newSignedSetup(t, tt.cosign)
			patch := writeFile(t, "n.patch", signedPatch)
			global := []string{"--env-file", s.envFile, "--db", dsn(dbPath(t))}
			for _, argv := range [][]string{{"run", "--once", s.pkg}, {"test", "pipeline", s.pkg}, {"backtest", patch}} {
				_, out, errOut := runCLICtx(t, context.Background(), s.env, append(global, argv...)...)
				containers, verified := s.started(t)
				if (containers > 0) != (tt.want == "") || (verified > 0) != (tt.cosign != "") {
					t.Errorf("%s: %d containers, %d verifications\n%s%s", argv[0], containers, verified, out, errOut)
				}
				if argv[0] == "run" && !strings.Contains(errOut, tt.want) {
					t.Errorf("run does not say %q:\n%s", tt.want, errOut)
				}
			}
			code, out, _ := runCLICtx(t, context.Background(), s.env, "--env-file", s.envFile, "check", s.pkg)
			if warned := strings.Contains(out, "cosign is not on the PATH"); code != 0 || warned != (tt.cosign == "") {
				t.Errorf("check: %d\n%s", code, out)
			}
		})
	}
}

// TestSignedActionRemoteNode: a remote node verifies by the engine's policy, having none of its own.
func TestSignedActionRemoteNode(t *testing.T) {
	t.Parallel()
	s := newSignedSetup(t, refusingCosign)
	rt := &Runtime{Env: func(k string) (string, bool) { v, ok := s.env[k]; return v, ok }}
	env, err := pipeline.ParseEnvironment([]byte(signedEnvironment))
	if err != nil {
		t.Fatal(err)
	}
	st := memoryStore(t)
	eng, err := engine.New(engine.Options{Store: st, Resolver: resolver(rt, env, false)})
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := pipeline.Load(s.pkg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := eng.Apply(ctx, pkg); err != nil {
		t.Fatal(err)
	}
	run, _, err := eng.Fire(ctx, "signed", "go", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	h, err := nodeapi.New(nodeapi.Options{Engine: eng, Token: testToken, Version: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	reported := sync.OnceFunc(cancel)
	hf := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
		if r.URL.Path == nodewire.PathFail || r.URL.Path == nodewire.PathDone {
			reported()
		}
	})
	s.env[NodeTokenEnv] = testToken
	var errb bytes.Buffer
	if code := Run(ctx, []string{"node", "--join", "https://engine:7070", "--state-dir", testdir.New(t)},
		IO{In: strings.NewReader(""), Out: &errb, Err: &errb}, "dev", func(node *Runtime) {
			node.Env, node.HTTPClient = rt.Env, &http.Client{Transport: handlerTransport{hf}}
		}); code != 0 {
		t.Fatalf("node: %d\n%s", code, errb.String())
	}
	ds, err := st.Deliveries(t.Context(), store.DeliveryFilter{Pipeline: "signed", RunID: run})
	if err != nil || len(ds) != 1 || ds[0].State != store.DeliveryDead || ds[0].ErrorClass != "signature" ||
		!strings.Contains(ds[0].ErrorMessage, "no matching signatures") {
		t.Fatalf("deliveries %+v, %v\n%s", ds, err, errb.String())
	}
	if containers, verified := s.started(t); containers != 0 || verified != 1 {
		t.Fatalf("%d containers, %d verifications", containers, verified)
	}
}
