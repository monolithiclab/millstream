//go:build e2e

// Package bench is the capacity benchmark (make capacity, spec section 16): one millstream serve process with its
// embedded node runs 20 pipelines of five one-in-one-out steps that each take 50 ms, over 2 KB payloads, with one
// live stream open per pipeline and retention and the insights projections running. It finds the highest arrival rate
// whose backlog stays bounded, holds it, and reports that rate, the latency and the engine's peak memory.
// docs/guides/deployment.md publishes the figures.
//
// The load is open-loop: webhooks open runs on a clock, whatever the engine keeps up with, so an engine too slow for a
// rate shows as a growing backlog instead of a slower load. Each pipeline gets one run a second holding its share of the
// items, the pipelines spread evenly over the second.
package bench

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	osexec "os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/monolithiclab/millstream/internal/store/postgres/pgtest"
)

const (
	pipelines = 20
	steps     = 5
	workMs    = 50
	// slots is the embedded node's: enough for 800 items a second, so the engine is the limit, not the node.
	slots = 200
	// stepConcurrency lets one pipeline use its share of the slots on any one step.
	stepConcurrency = slots / pipelines
	// levelTime is how long the search holds each rate it tries: long enough for a tenth too much load to show as a
	// backlog beyond the bound.
	levelTime = time.Minute
	// backlogSeconds is the bound: a rate is sustained when the items in flight at the end are at most this many
	// seconds of arrivals. A steady engine holds well under one.
	backlogSeconds = 3
	// drainTime is how long a level's backlog may take to finish before the next level gets a new deployment.
	drainTime = 2 * time.Minute
)

// settings are the benchmark's knobs, from the environment.
type settings struct {
	hold   time.Duration // BENCH_DURATION: how long the rate found is held
	rate   float64       // BENCH_RATE: hold this rate, in items per second, instead of searching for the ceiling
	maxRSS float64       // BENCH_MAX_RSS_MB: fail above this peak memory, zero for no check
	stores []string      // BENCH_STORES: sqlite, postgres
}

func settingsFromEnv(t *testing.T) settings {
	t.Helper()
	d, ok := os.LookupEnv("BENCH_DURATION")
	if !ok {
		t.Skip("the capacity benchmark runs with BENCH_DURATION set: make capacity")
	}
	number := func(name string) float64 {
		v, err := strconv.ParseFloat(cmp.Or(os.Getenv(name), "0"), 64)
		if err != nil || v < 0 {
			t.Fatalf("%s=%q: want a positive number", name, os.Getenv(name))
		}
		return v
	}
	hold, err := time.ParseDuration(d)
	if err != nil || hold <= 0 {
		t.Fatalf("BENCH_DURATION=%q: want a positive duration", d)
	}
	return settings{hold: hold, rate: number("BENCH_RATE"), maxRSS: number("BENCH_MAX_RSS_MB"),
		stores: strings.Split(cmp.Or(os.Getenv("BENCH_STORES"), "sqlite,postgres"), ",")}
}

// level is what one rate gave.
type level struct {
	rate          float64 // items per second asked for
	fed, done     int     // items fed and finished while it lasted
	inFlight      int     // items fed and not finished at its end
	p50, p95, p99 time.Duration
	peakRSS       float64 // MB
	failed        int64   // webhooks refused
}

// sustained reports whether the engine kept up.
func (l level) sustained() bool {
	return l.failed == 0 && float64(l.inFlight) <= max(backlogSeconds*l.rate, pipelines)
}

func (l level) String() string {
	return fmt.Sprintf("%.0f items/s: fed %d, done %d, in flight %d, p50 %s, p95 %s, p99 %s, engine peak %.0f MB, "+
		"refused %d", l.rate, l.fed, l.done, l.inFlight, l.p50, l.p95, l.p99, l.peakRSS, l.failed)
}

func TestBench(t *testing.T) {
	s := settingsFromEnv(t)
	t.Cleanup(pgtest.Stop)
	root := repoRoot(t)
	out := filepath.Join(root, "build", "bench")
	if err := os.MkdirAll(out, 0o750); err != nil {
		t.Fatal(err)
	}
	var report strings.Builder
	fmt.Fprintf(&report, "# Capacity benchmark\n\n%s. %d pipelines of %d steps of %d ms, 2 KB payloads, %d slots. "+
		"Held for %s.\n\n| Store | Items/s | Step deliveries/s | p50 | p95 | p99 | Engine peak memory |\n"+
		"| --- | --- | --- | --- | --- | --- | --- |\n", machine(), pipelines, steps, workMs, slots, s.hold)
	for _, name := range s.stores {
		t.Run(name, func(t *testing.T) {
			l := start(t, root, name).measure(s)
			fmt.Fprintf(&report, "| %s | %.0f | %.0f | %s | %s | %s | %.0f MB |\n", name, l.rate, l.rate*steps, l.p50, l.p95,
				l.p99, l.peakRSS)
			if !l.sustained() {
				t.Errorf("not sustained: %s", l)
			}
			if s.maxRSS > 0 && l.peakRSS > s.maxRSS {
				t.Errorf("the engine's memory peaked at %.0f MB, over %.0f MB (spec section 6.5)", l.peakRSS, s.maxRSS)
			}
		})
	}
	t.Logf("\n%s", report.String())
	if err := os.WriteFile(filepath.Join(out, "report.md"), []byte(report.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

// measure returns the level held for the report: at settings.rate, or at the ceiling it finds first.
func (d *deployment) measure(s settings) level {
	if s.rate > 0 {
		d.run(min(s.rate, 20), 10*time.Second) // processes started, caches warm
		d = d.idle()
		return d.logged("hold", s.rate, s.hold)
	}
	good, bad := 0.0, 0.0
	for rate := 25.0; bad == 0; rate *= 2 {
		if l := d.logged("search", rate, levelTime); l.sustained() {
			good = rate
		} else {
			bad = rate
		}
		d = d.idle()
	}
	if good == 0 {
		d.t.Fatal("25 items/s is not sustained: nothing to measure on this machine")
	}
	for bad/good > 1.1 {
		rate := (good + bad) / 2
		if l := d.logged("search", rate, levelTime); l.sustained() {
			good = rate
		} else {
			bad = rate
		}
		d = d.idle()
	}
	// A minute's ceiling may not last: the store grows, and retention and the projections take their turn.
	for {
		l := d.logged("hold", good, s.hold)
		if l.sustained() {
			return l
		}
		d = d.idle()
		good *= 0.9
	}
}

func (d *deployment) logged(what string, rate float64, dur time.Duration) level {
	l := d.run(rate, dur)
	d.t.Logf("%s %s: %s (sustained %t)", d.name, what, l, l.sustained())
	return l
}

// deployment is one serve process over a new store, its pipelines applied.
type deployment struct {
	t       *testing.T
	root    string
	name    string
	url     string
	pid     int
	exited  chan struct{}
	tokens  []string // each pipeline's webhook token
	client  *http.Client
	latency *os.File // the last steps' file, read up to its last whole line
	partial []byte
	fed     int // since the start
	done    int
	stop    func() // ends the engine and its streams, once
	ctx     context.Context
}

// start builds the binaries, applies the pipelines and serves them.
func start(t *testing.T, root, name string) *deployment {
	t.Helper()
	dir := t.TempDir() // on disk, as a deployment's
	binary := filepath.Join(dir, "millstream")
	build(t, root, binary, "./cmd/millstream")
	action := filepath.Join(dir, "action")
	build(t, root, action, "./internal/e2e/bench/action", "-tags", "e2e")

	latency := filepath.Join(dir, "latency")
	f, err := os.Create(latency) // #nosec G304 -- the test's directory
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	dsn := "sqlite://" + filepath.Join(dir, "state", "millstream.db")
	if name == "postgres" {
		dsn = pgtest.Durable(t)
	}
	env := append(slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "MILLSTREAM_") }),
		"MILLSTREAM_STORE_DSN="+dsn, "MILLSTREAM_RETENTION_EVENTS=30d", "MILLSTREAM_RETENTION_EVERY=1m",
		"MILLSTREAM_ENVIRONMENT=production")
	apply := []string{"apply", "--direct"}
	for i := range pipelines {
		apply = append(apply, writePackage(t, filepath.Join(dir, "packages", pipelineName(i)), i, action, latency))
	}
	cmd := osexec.Command(binary, apply...) // #nosec G204 -- the binary built above
	cmd.Env, cmd.Dir = env, dir
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("apply: %v\n%s", err, b)
	}
	tokens := map[string]string{}
	for _, m := range regexp.MustCompile(`/hooks/(\S+)/load with Authorization: Bearer (\S+)`).FindAllSubmatch(b, -1) {
		tokens[string(m[1])] = string(m[2])
	}

	addr := freeAddr(t)
	serve := osexec.Command(binary, "serve", "--listen", addr, "--slots", strconv.Itoa(slots)) // #nosec G204 -- as above
	serve.Env, serve.Dir = env, dir
	log, err := os.Create(filepath.Join(root, "build", "bench", name+".log")) // #nosec G304 -- under build/
	if err != nil {
		t.Fatal(err)
	}
	serve.Stdout, serve.Stderr = log, log
	if err := serve.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &deployment{t: t, root: root, name: name, ctx: ctx, url: "http://" + addr, pid: serve.Process.Pid,
		exited: make(chan struct{}), latency: f, client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 4 * pipelines}}}
	go func() { _ = serve.Wait(); close(d.exited) }()
	d.stop = sync.OnceFunc(func() {
		cancel()
		_ = serve.Process.Signal(syscall.SIGTERM)
		select {
		case <-d.exited:
		case <-time.After(30 * time.Second):
			_ = serve.Process.Kill()
			<-d.exited
		}
		_ = log.Close()
	})
	t.Cleanup(d.stop)
	for i := range pipelines {
		token := tokens[pipelineName(i)]
		if token == "" {
			t.Fatalf("no webhook token for %s in:\n%s", pipelineName(i), b)
		}
		d.tokens = append(d.tokens, token)
	}
	d.waitServing()
	for i := range pipelines {
		d.watch(i)
	}
	return d
}

func pipelineName(i int) string { return fmt.Sprintf("bench-%02d", i) }

// writePackage writes pipeline i: the feed, the steps in a chain, and a retention that has work to do.
func writePackage(t *testing.T, dir string, i int, action, latency string) string {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "pipeline: %s\ntriggers:\n  load: { webhook: { rate: 100/s } }\nstreams:\n", pipelineName(i))
	for s := range steps {
		fmt.Fprintf(&b, "  items.s%d: { retention: 1h }\n", s)
	}
	fmt.Fprintf(&b, "steps:\n  feed:\n    action: ./actions/bench\n    in: trigger.load\n    out: items.s0\n"+
		"    concurrency: 4\n    config: { mode: feed }\n")
	for s := 1; s < steps; s++ {
		fmt.Fprintf(&b, "  work%d:\n    action: ./actions/bench\n    in: items.s%d\n    out: items.s%d\n    concurrency: %d\n"+
			"    config: { mode: work, workMs: %d }\n", s, s-1, s, stepConcurrency, workMs)
	}
	fmt.Fprintf(&b, "  work%d:\n    action: ./actions/bench\n    in: items.s%d\n    out: items.done\n    concurrency: %d\n"+
		"    config: { mode: last, workMs: %d, out: %q }\n", steps, steps-1, stepConcurrency, workMs, latency)
	actionDir := filepath.Join(dir, "actions", "bench")
	bin := filepath.Join(actionDir, "bin", runtime.GOOS+"-"+runtime.GOARCH)
	if err := os.MkdirAll(bin, 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := "name: bench\nversion: 0.1.0\ndescription: The benchmark's action\nkind: exec\neffects: none\n" +
		"input: { type: object }\noutput: { type: object }\nconfig: { type: object }\nruntime: { exec: { command: [bench] } }\n"
	if err := errors.Join(
		os.WriteFile(filepath.Join(dir, "pipeline.yaml"), []byte(b.String()), 0o600),
		os.WriteFile(filepath.Join(actionDir, "action.yaml"), []byte(manifest), 0o600),
		os.Link(action, filepath.Join(bin, "bench")),
	); err != nil {
		t.Fatal(err)
	}
	return dir
}

// waitServing waits until the engine answers.
func (d *deployment) waitServing() {
	for range 300 {
		resp, err := d.client.Get(d.url + "/api/v1/pipelines")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-d.exited:
			d.t.Fatalf("the engine exited: read build/bench/%s.log", d.name)
		case <-time.After(100 * time.Millisecond):
		}
	}
	d.t.Fatalf("the engine does not answer: read build/bench/%s.log", d.name)
}

// watch holds pipeline i's live stream open, as a page showing its graph does, until the test ends.
func (d *deployment) watch(i int) {
	req, err := http.NewRequestWithContext(d.ctx, http.MethodGet, d.url+"/api/v1/live/pipelines/"+pipelineName(i), http.NoBody)
	if err != nil {
		d.t.Fatal(err)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		d.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		d.t.Fatalf("live stream of %s: %s", pipelineName(i), resp.Status)
	}
	go func() {
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
	}()
}

// run feeds rate items a second for dur and returns what it gave.
func (d *deployment) run(rate float64, dur time.Duration) level {
	l := level{rate: rate}
	d.readLatencies() // what finished before does not count
	stopRSS := d.sampleRSS(&l.peakRSS)
	var failed atomic.Int64
	var posts sync.WaitGroup
	var latencies []int
	tick := time.NewTicker(time.Second / pipelines)
	defer tick.Stop()
	began := time.Now()
	owed := 0.0
	for n := 0; time.Since(began) < dur; n++ {
		<-tick.C
		// What the clock owes by now, so a late tick is caught up rather than lost.
		count := int(rate*time.Since(began).Seconds() - owed)
		if count == 0 {
			continue
		}
		owed += float64(count)
		l.fed += count
		posts.Go(func() {
			if err := d.post(n%pipelines, count); err != nil {
				failed.Add(1)
				d.t.Logf("webhook: %v", err)
			}
		})
		if n%pipelines == 0 {
			latencies = append(latencies, d.readLatencies()...)
		}
	}
	posts.Wait()
	latencies = append(latencies, d.readLatencies()...)
	stopRSS()
	d.fed += l.fed
	l.done, l.failed, l.inFlight = len(latencies), failed.Load(), d.fed-d.done
	slices.Sort(latencies)
	if n := len(latencies); n > 0 {
		at := func(p float64) time.Duration { return time.Duration(latencies[int(p*float64(n-1))]) * time.Millisecond }
		l.p50, l.p95, l.p99 = at(0.50), at(0.95), at(0.99)
	}
	return l
}

func (d *deployment) post(i, count int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/hooks/"+pipelineName(i)+"/load",
		strings.NewReader(fmt.Sprintf(`{"count":%d}`, count)))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+d.tokens[i])
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: %s", resp.Status, body)
	}
	return nil
}

// readLatencies returns the latencies, in milliseconds, of the items finished since the last call.
func (d *deployment) readLatencies() []int {
	b, err := io.ReadAll(d.latency)
	if err != nil {
		d.t.Fatal(err)
	}
	b = append(d.partial, b...)
	end := bytes.LastIndexByte(b, '\n') + 1
	d.partial = bytes.Clone(b[end:])
	var ms []int
	sc := bufio.NewScanner(bytes.NewReader(b[:end]))
	for sc.Scan() {
		n, err := strconv.Atoi(sc.Text())
		if err != nil {
			d.t.Fatalf("latency file: %v", err)
		}
		ms = append(ms, n)
	}
	d.done += len(ms)
	return ms
}

// idle returns a deployment with nothing in flight, for the next level: d once every item fed is finished, or a new one,
// over a new store, when the last level left d more than it finishes in drainTime.
func (d *deployment) idle() *deployment {
	deadline := time.Now().Add(drainTime)
	for d.readLatencies(); d.done < d.fed; d.readLatencies() {
		if time.Now().After(deadline) {
			d.t.Logf("%s: %d items still in flight after %s: starting again on a new store", d.name, d.fed-d.done, drainTime)
			d.stop()
			return start(d.t, d.root, d.name)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return d
}

// sampleRSS records the engine process's peak resident memory, in MB, until the function it returns is called. The
// actions are processes of their own and do not count.
func (d *deployment) sampleRSS(peak *float64) (stop func()) {
	quit, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				return
			case <-tick.C:
				out, err := osexec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(d.pid)).Output() // #nosec G204 -- our pid
				kb, perr := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
				if err == nil && perr == nil {
					*peak = max(*peak, kb/1024)
				}
			}
		}
	}()
	return func() { close(quit); <-stopped }
}

func build(t *testing.T, root, out, pkg string, flags ...string) {
	t.Helper()
	cmd := osexec.Command("go", append(append([]string{"build", "-ldflags=-s -w", "-o", out}, flags...), pkg)...) // #nosec G204
	cmd.Dir = root
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, b)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// machine names what the figures were measured on.
func machine() string {
	cpu := runtime.GOARCH
	if b, err := osexec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
		cpu = strings.TrimSpace(string(b))
	} else if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		if m := regexp.MustCompile(`model name\s*: (.*)`).FindSubmatch(b); m != nil {
			cpu = string(m[1])
		}
	}
	return fmt.Sprintf("%s, %d cores, %s, %s", cpu, runtime.NumCPU(), runtime.GOOS, runtime.Version())
}
