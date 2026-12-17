package pipeline

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// fakeImages serves canned local images.
type fakeImages struct {
	images map[string]Image
	tags   map[string][]string
}

func (f fakeImages) Inspect(ref string) (Image, error) {
	img, ok := f.images[ref]
	if !ok {
		return Image{}, fmt.Errorf("no such image: %s", ref)
	}
	return img, nil
}

func (f fakeImages) Tags(repo string) ([]string, error) {
	if repo == "broken/x" {
		return nil, errors.New("daemon down")
	}
	return f.tags[repo], nil
}

const (
	idReport = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	idScore1 = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	idScore2 = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	digest2  = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
)

func scoreLabel(version string) map[string]string {
	return map[string]string{ManifestLabel: `{"name": "lab/score", "version": "` + version + `", "kind": "container",
		"input": {"type": "object"}, "runtime": {"container": {"command": ["/score"], "network": ["api.example.com"]}}}`}
}

var testImages = fakeImages{
	images: map[string]Image{
		"report:dev":                      {ID: idReport},
		"ghcr.io/lab/actions/score:1.2.0": {ID: idScore1, Labels: scoreLabel("1.2.0")},
		"ghcr.io/lab/actions/score:1.10.0": {ID: idScore2, Labels: scoreLabel("1.10.0"),
			RepoDigests: []string{"mirror.example/score@sha256:9999", "ghcr.io/lab/actions/score@" + digest2}},
		"ghcr.io/lab/actions/score:2.0.0":   {ID: idScore1, Labels: scoreLabel("2.0.1")},
		"ghcr.io/lab/actions/nolabel:1.0.0": {ID: idScore1},
		"ghcr.io/lab/actions/exec:1.0.0": {ID: idScore1, Labels: map[string]string{
			ManifestLabel: `{"name": "lab/exec", "version": "1.0.0", "kind": "exec", "runtime": {"exec": {"command": ["x"]}}}`}},
	},
	tags: map[string][]string{
		"ghcr.io/lab/actions/score":   {"1.2.0", "1.10.0", "latest", "2.0.0", "1.9", "v1.11.0"},
		"ghcr.io/lab/actions/nolabel": {"1.0.0"},
		"ghcr.io/lab/actions/exec":    {"1.0.0"},
	},
}

const containerManifest = `
name: report
version: 0.1.0
kind: container
runtime: { container: { image: "report:dev", command: [/report, --plain] } }
`

func containerPackage(lock string) *Package {
	pkg := &Package{Dir: "/pkg", Files: map[string][]byte{"actions/report/action.yaml": []byte(containerManifest)}}
	if lock != "" {
		pkg.Files[LockFile] = []byte(lock)
	}
	return pkg
}

func testResolver(ignoreLock bool) Resolver {
	r := Resolver{Images: testImages, IgnoreLock: ignoreLock,
		Registries: map[string]RegistryConfig{"lab": {Repository: "ghcr.io/lab/actions"}}}
	r.Registry = Registry{Resolver: r}
	return r
}

func TestResolveLocalContainer(t *testing.T) {
	t.Parallel()
	a, err := testResolver(false).Resolve(containerPackage(""), "./actions/report")
	if err != nil {
		t.Fatal(err)
	}
	if a.Kind != KindContainer || a.Image != "report:dev" || a.Pin != idReport || a.ImageDigest != idReport ||
		!a.Unpinned || a.Network || strings.Join(a.Command, " ") != "/report --plain" || a.Lifecycle != LifecycleLong {
		t.Fatalf("action %+v", a)
	}
	locked := "actions:\n  ./actions/report: { image: report:dev, digest: " + idReport + " }\n"
	if a, err := testResolver(false).Resolve(containerPackage(locked), "./actions/report"); err != nil || a.Unpinned {
		t.Fatalf("locked: %+v, %v", a, err)
	}
	stale := "actions:\n  ./actions/report: { image: report:dev, digest: " + idScore1 + " }\n"
	if _, err := testResolver(false).Resolve(containerPackage(stale), "./actions/report"); err == nil ||
		!strings.Contains(err.Error(), "millstream.lock pins") {
		t.Fatalf("a digest mismatch: %v", err)
	}
	if a, err := testResolver(true).Resolve(containerPackage(stale), "./actions/report"); err != nil || a.Unpinned {
		t.Fatalf("ignoring the lock: %+v, %v", a, err)
	}
	if _, err := (Resolver{}).Resolve(containerPackage(""), "./actions/report"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("without a container runtime: %v", err)
	}
}

func TestResolveContainerManifestErrors(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"no image":      "name: r\nkind: container\n",
		"unknown key":   "name: r\nkind: container\nruntime: { container: { image: x, ports: [80] } }\n",
		"image list":    "name: r\nkind: container\nruntime: { container: { image: [x] } }\n",
		"command str":   "name: r\nkind: container\nruntime: { container: { image: x, command: /r } }\n",
		"network empty": "name: r\nkind: container\nruntime: { container: { image: x, network: [\"\"] } }\n",
		"missing image": "name: r\nkind: container\nruntime: { container: { image: absent:1 } }\n",
		"bad lock":      "",
	}
	for name, manifest := range tests {
		t.Run(name, func(t *testing.T) {
			pkg := containerPackage("")
			if manifest != "" {
				pkg.Files["actions/report/action.yaml"] = []byte(manifest)
			} else {
				pkg.Files[LockFile] = []byte("actions: { ./actions/report: { image: x } }\n")
			}
			if _, err := testResolver(false).Resolve(pkg, "./actions/report"); err == nil {
				t.Fatal("no error")
			}
		})
	}
}

func TestResolveRegistry(t *testing.T) {
	t.Parallel()
	tests := []struct {
		ref, lock                        string
		wantVersion, wantPin, wantDigest string
		wantUnpinned                     bool
	}{
		{ref: "lab/score@1", wantVersion: "1.10.0", wantPin: "ghcr.io/lab/actions/score@" + digest2, wantDigest: digest2,
			wantUnpinned: true},
		{ref: "lab/score@1.2", wantVersion: "1.2.0", wantPin: idScore1, wantDigest: idScore1, wantUnpinned: true},
		{ref: "lab/score@1.2.0", wantVersion: "1.2.0", wantPin: idScore1, wantDigest: idScore1, wantUnpinned: true},
		{ref: "lab/score@1",
			lock:        "actions:\n  lab/score@1: { version: 1.2.0, image: ghcr.io/lab/actions/score:1.2.0, digest: " + idScore1 + " }\n",
			wantVersion: "1.2.0", wantPin: idScore1, wantDigest: idScore1},
	}
	for _, tt := range tests {
		t.Run(tt.ref+tt.lock, func(t *testing.T) {
			a, err := testResolver(false).Resolve(containerPackage(tt.lock), tt.ref)
			if err != nil {
				t.Fatal(err)
			}
			if a.Ref != tt.ref || a.Name != "lab/score" || a.Version != tt.wantVersion || a.Pin != tt.wantPin ||
				a.ImageDigest != tt.wantDigest || a.Unpinned != tt.wantUnpinned || !a.Network || a.Dir != "" ||
				a.Input == nil || a.Image != "ghcr.io/lab/actions/score:"+tt.wantVersion {
				t.Fatalf("action %+v", a)
			}
		})
	}
}

// TestRegistrySignature: an action of a namespace that names its signer carries it, and check warns when this machine
// cannot verify it, as a step's action and as a fallback.
func TestRegistrySignature(t *testing.T) {
	t.Parallel()
	r := Resolver{Images: testImages, Registries: map[string]RegistryConfig{
		"lab": {Repository: "ghcr.io/lab/actions", Identity: "^me$", Issuer: "https://i"}}}
	r.Registry = Registry{Resolver: r}
	a, err := r.Resolve(containerPackage(""), "lab/score@1")
	if err != nil || a.Signature == nil || *a.Signature != (Signature{Identity: "^me$", Issuer: "https://i"}) {
		t.Fatalf("action %+v, %v", a, err)
	}
	if a, err := testResolver(false).Resolve(containerPackage(""), "lab/score@1"); err != nil || a.Signature != nil {
		t.Fatalf("without a signer: %+v, %v", a, err)
	}
	pkg := checkPackage(t, checkHeader+"steps: { s: { action: ./actions/score, in: trigger.go, "+
		"fallback: { action: lab/score@1 } }, r: { action: lab/score@1, in: trigger.go } }\n")
	for _, noCosign := range []bool{false, true} {
		warned := 0
		for _, d := range Check(pkg, r, envOf(nil), CheckOptions{NoCosign: noCosign}) {
			if d.Severity == SeverityWarning && strings.Contains(d.Message, "cosign is not on the PATH") {
				warned++
			}
		}
		if want := map[bool]int{true: 2}[noCosign]; warned != want {
			t.Errorf("cosign missing %v: %d warnings, want %d", noCosign, warned, want)
		}
	}
}

// TestSignatureByRepository: a signer covers every image under its repository, however it is named, up to a path
// boundary; the longest prefix wins.
func TestSignatureByRepository(t *testing.T) {
	t.Parallel()
	signedBy := func(repo, id string) RegistryConfig {
		return RegistryConfig{Repository: repo, Identity: "^" + id + "$", Issuer: "https://i"}
	}
	r := Resolver{Images: testImages, Registries: map[string]RegistryConfig{
		"acme": signedBy("ghcr.io/acme/actions/", "acme"), "inner": signedBy("ghcr.io/acme/actions/inner", "inner"),
		"same": {Repository: "ghcr.io/acme/actions"}, "open": {Repository: "ghcr.io/acme/actions/inner/open"},
		"hub": signedBy("acme", "hub"), "official": signedBy("docker.io/library", "official"),
		"gh": signedBy("ghcr.io/library", "gh")}}
	for image, want := range map[string]string{
		"ghcr.io/acme/actions/score:1.0.0":        "acme",
		"GHCR.io:443/acme/actions/score":          "acme",
		"ghcr.io/acme/actions-x/score:1.0.0":      "",
		"ghcr.io/acme/other:1":                    "",
		"ghcr.io/acme/actions/inner/score:1":      "inner",
		"ghcr.io/acme/actions/inner/open/score:1": "inner",
		"ghcr.io/acme/actions/innermost/score:1":  "acme",
		"acme/score:1":                            "hub",
		"index.docker.io/acme/score@" + digest2:   "hub",
		"alpine:3":                                "official",
		"ghcr.io/library/score:1":                 "gh",
		"localhost:5000/acme/score":               "",
	} {
		got := ""
		if s := r.signatureOf(image, idReport); s != nil {
			got = strings.Trim(s.Identity, "^$")
		}
		if got != want {
			t.Errorf("%s is signed by %q, want %q", image, got, want)
		}
	}
	// A local container action, by its image's name or by the repository of its pin.
	r.Registries = map[string]RegistryConfig{"acme": signedBy("mirror.example", "acme")}
	r.Images = fakeImages{images: map[string]Image{
		"report:dev": {ID: idReport, RepoDigests: []string{"mirror.example/score@" + digest2}}}}
	if a, err := r.Resolve(containerPackage(""), "./actions/report"); err != nil || a.Signature == nil {
		t.Fatalf("a retagged image: %+v, %v", a, err)
	}
}

func TestResolveRegistryErrors(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, ref, lock, want string }{
		{"unmapped namespace", "other/score@1", "", "namespace other is not mapped"},
		{"bad range", "lab/score@^1", "", "range"},
		{"range too long", "lab/score@1.2.3.4", "", "range"},
		{"no tag in range", "lab/score@3", "", "no local image"},
		{"version mismatch", "lab/score@2", "", "declares version"},
		{"no label", "lab/nolabel@1", "", "has no io.millstream.manifest label"},
		{"exec label", "lab/exec@1", "", "a registry action is a container action"},
		{"absent image", "lab/absent@1", "", "no local image"},
		{"lock outside the range", "lab/score@2",
			"actions:\n  lab/score@2: { version: 1.2.0, image: ghcr.io/lab/actions/score:1.2.0, digest: " + idScore1 + " }\n",
			"outside the range"},
		{"lock digest mismatch", "lab/score@1",
			"actions:\n  lab/score@1: { version: 1.2.0, image: ghcr.io/lab/actions/score:1.2.0, digest: " + idScore2 + " }\n",
			"millstream.lock pins"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := testResolver(false).Resolve(containerPackage(tt.lock), tt.ref)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
	r := Resolver{}
	r.Registry = Registry{Resolver: r}
	if _, err := r.Resolve(containerPackage(""), "lab/score@1"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("without a container runtime: %v", err)
	}
	broken := testResolver(false)
	broken.Registries = map[string]RegistryConfig{"lab": {Repository: "broken"}}
	broken.Registry = Registry{Resolver: broken}
	if _, err := broken.Resolve(containerPackage(""), "lab/x@1"); err == nil || !strings.Contains(err.Error(), "daemon down") {
		t.Fatalf("tags failing: %v", err)
	}
}
