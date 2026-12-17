//go:build e2e

package insights

import (
	"fmt"
	"testing"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/store"
	"github.com/monolithiclab/millstream/internal/store/sqlite"
)

// Variants the e2e build adds: the default build covers the same paths through the other tests.

// The projector records what it finds, updates it on the next pass, and resolves what clears: a day later, after
// a clean quick run, the failures and the unschedulable step are gone from the window.
func TestProjectLifecycle(t *testing.T) {
	s := fixture(t)
	if err := Project(s.ctx, s.st, s.p, now, Config{}); err != nil {
		t.Fatal(err)
	}
	if err := Project(s.ctx, s.st, s.p, now.Add(time.Minute), Config{}); err != nil { // same findings: same rows
		t.Fatal(err)
	}
	ins, err := s.st.Insights(s.ctx, store.InsightFilter{Pipeline: "shop", State: store.InsightOpen})
	if err != nil || len(ins) != 6 {
		t.Fatalf("open insights = %d, %v; want 6", len(ins), err)
	}
	s.quickRun("later", now.Add(26*time.Hour))
	if err := Project(s.ctx, s.st, s.p, now.Add(27*time.Hour), Config{}); err != nil {
		t.Fatal(err)
	}
	states := map[string]store.InsightState{}
	all, err := s.st.Insights(s.ctx, store.InsightFilter{Pipeline: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	for _, in := range all {
		states[in.Kind+"/"+in.Scope+"/"+string(in.State)] = in.State
	}
	for _, want := range []string{"failureCluster/score/resolved", "unschedulable/publish/resolved",
		"slowStep/score/resolved", "cost/score/open"} {
		if _, ok := states[want]; !ok {
			t.Errorf("no %s insight; have %v", want, states)
		}
	}
}

// An applied proposal measured on a real store: the run on its revision costs per output what the run before did, so
// it missed, and its outcome and missedEffect are recorded; a rollback resolves the insight.
func TestMeasureOnStore(t *testing.T) {
	c := &clock{t: now.Add(-3 * time.Hour)}
	st, err := sqlite.Open(sqlite.Memory, sqlite.Options{Now: c.Now, Rand: half})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	s := simOn(t, st, c, shop)
	s.apply(shop)
	cfg := Config{MeasureRuns: 1, MeasureMinItems: 2}
	project := func() {
		t.Helper()
		s.clock.advance(time.Minute)
		if err := Project(s.ctx, s.st, s.p, s.clock.Now(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	s.quickRun("before", s.clock.Now())
	project()
	base := fmt.Sprintf("%x", len(shop))
	if _, err := st.CreateProposal(s.ctx, store.NewProposal{ID: "pr_1", Pipeline: "shop", Kind: store.ProposalConfig,
		BaseRevision: base, Patch: "p", PatchSHA256: "sha", Paths: []string{"pipeline.yaml"}, Fingerprint: "f",
		Insights: []string{Fingerprint(pipeline.InsightCost, "shop", "score")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.StartValidation(s.ctx, "pr_1", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecordValidation(s.ctx, store.Validation{ID: "pr_1", Report: []byte(`{}`), Passed: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AcceptProposal(s.ctx, "pr_1", "sha", "ana"); err != nil {
		t.Fatal(err)
	}
	s.clock.advance(time.Minute)
	if _, err := st.ApplyRevision(s.ctx, store.PackageRecord{Hash: "patched", Bundle: []byte("x"), Pipeline: s.p,
		Proposals: []string{"pr_1"}}); err != nil {
		t.Fatal(err)
	}
	project()
	if p, err := st.Proposal(s.ctx, "pr_1"); err != nil || p.Outcome != nil {
		t.Fatalf("measured before a run settled: %+v, %v", p.Outcome, err)
	}
	s.quickRun("after", s.clock.Now().Add(time.Minute))
	project()
	p, err := st.Proposal(s.ctx, "pr_1")
	if err != nil || p.Outcome == nil || p.Outcome.Verdict != store.OutcomeMissed || *p.Outcome.After.Figure != 0.01 ||
		p.Outcome.Before.Items != 2 || p.Outcome.Revision != 2 {
		t.Fatalf("outcome = %+v, %v", p.Outcome, err)
	}
	state := func() store.InsightState {
		t.Helper()
		ins, err := st.Insights(s.ctx, store.InsightFilter{Pipeline: "shop"})
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range ins {
			if in.Kind == pipeline.InsightMissedEffect {
				return in.State
			}
		}
		return ""
	}
	if got := state(); got != store.InsightOpen {
		t.Fatalf("missedEffect is %q, want open", got)
	}
	if _, err := st.Rollback(s.ctx, "shop", 0); err != nil {
		t.Fatal(err)
	}
	project()
	if got := state(); got != store.InsightResolved {
		t.Fatalf("missedEffect is %q after a rollback, want resolved", got)
	}
}
