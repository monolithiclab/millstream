package insights

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/store"
)

// release is a pipeline's store around an applied proposal: what measure reads, from lists. Revision 1 is the
// proposal's base, revision 2 applies it, two days before now; a person decides every item at the gate.
type release struct {
	store.Store
	active    store.RevisionID
	revisions []store.Revision
	proposals []store.Proposal
	events    []store.Event
	runs      []store.Run
	ds        []store.Delivery
	audits    []store.Audit
	insights  []store.Insight
	recorded  store.InsightReport
}

func (r *release) ActiveRevision(context.Context, string) (store.RevisionID, error) {
	return r.active, nil
}

func (r *release) Revisions(context.Context, string) ([]store.Revision, error) {
	return r.revisions, nil
}

func (r *release) Proposals(context.Context, store.ProposalFilter) ([]store.Proposal, error) {
	return slices.Clone(r.proposals), nil
}

func (r *release) Insights(context.Context, store.InsightFilter) ([]store.Insight, error) {
	return r.insights, nil
}

func (r *release) PipelineEvents(_ context.Context, f store.EventFilter) ([]store.Event, error) {
	return slices.DeleteFunc(slices.Clone(r.events), func(ev store.Event) bool {
		return f.RunID != "" && ev.RunID != f.RunID || !slices.Contains(f.Kinds, ev.Kind) || ev.TS.Before(f.Since)
	}), nil
}

func (r *release) Runs(_ context.Context, f store.RunFilter) ([]store.Run, error) {
	out := slices.DeleteFunc(slices.Clone(r.runs), func(x store.Run) bool {
		return f.After.Seq > 0 && cmp.Or(x.StartedAt.Compare(f.After.StartedAt), cmp.Compare(x.Seq, f.After.Seq)) >= 0
	})
	slices.SortFunc(out, func(a, b store.Run) int { return b.StartedAt.Compare(a.StartedAt) })
	return out[:min(len(out), f.Limit)], nil
}

func (r *release) Deliveries(_ context.Context, f store.DeliveryFilter) ([]store.Delivery, error) {
	return slices.DeleteFunc(slices.Clone(r.ds), func(x store.Delivery) bool {
		return f.RunID != "" && x.RunID != f.RunID || f.Step != "" && x.Step != f.Step || x.CreatedAt.Before(f.Since)
	}), nil
}

func (r *release) Audits(_ context.Context, f store.AuditFilter) ([]store.Audit, error) {
	return slices.DeleteFunc(slices.Clone(r.audits), func(x store.Audit) bool { return x.RunID != f.RunID }), nil
}

func (r *release) Items(context.Context, store.ItemFilter) ([]store.Item, error) { return nil, nil }

func (r *release) RecordOutcome(_ context.Context, id string, o store.Outcome) error {
	i := slices.IndexFunc(r.proposals, func(p store.Proposal) bool { return p.ID == id })
	if r.proposals[i].Outcome != nil {
		return store.ErrConflict
	}
	r.proposals[i].Outcome = &o
	return nil
}

func (r *release) RecordInsights(_ context.Context, rep store.InsightReport) error {
	r.recorded = rep
	return nil
}

var appliedAt = now.Add(-48 * time.Hour)

// lessonsReport is the validation of a lessons proposal whose patched replay agrees with nine reviews of ten where
// the base's agreed with half of them: it predicts a fifth of the edits.
const lessonsReport = `{"backtest":{"report":{"before":{"reviewed":20,"reviewAgreement":0.5},
"after":{"reviewed":20,"reviewAgreement":0.9},"steps":[]}}}`

// newRelease is a release of a lessons proposal answering the gate's reviewPattern: five runs of eight items before
// it, four edited in each, and five after, with edited of the eight edited.
func newRelease(edited int) *release {
	r := &release{active: 2}
	for i, hash := range []string{"base", "patched"} {
		r.revisions = append(r.revisions, store.Revision{ID: store.RevisionID(i + 1), PackageHash: hash,
			AppliedAt: appliedAt.Add(time.Duration(i-1) * 24 * time.Hour), PipelineJSON: []byte(`{"pipeline":"shop"}`)})
	}
	r.insights = []store.Insight{{ID: "in_gate", Kind: pipeline.InsightReviewPattern, Scope: "gate"}}
	r.proposals = []store.Proposal{{State: store.ProposalAccepted, Report: []byte(lessonsReport),
		DecidedAt: appliedAt.Add(-time.Minute),
		NewProposal: store.NewProposal{ID: "pr_1", Pipeline: "shop", Kind: store.ProposalLessons, Steps: []string{"score"},
			BaseRevision: "base",
			Insights:     []string{"in_gone", "in_gate"}}}}
	r.event(appliedAt, "", store.EventProposalApplied,
		`{"id":"pr_1","revision":2,"packageHash":"patched","parent":"base"}`)
	r.event(appliedAt, "", store.EventRevisionApplied, `{"revision":2,"packageHash":"patched"}`)
	for i := range 5 {
		r.run(fmt.Sprint("b", i), 1, appliedAt.Add(time.Duration(i-6)*time.Hour), 8, 4)
		r.run(fmt.Sprint("a", i), 2, appliedAt.Add(time.Duration(i+1)*time.Hour), 8, edited)
	}
	return r
}

func (r *release) event(at time.Time, run, kind, data string) {
	r.events = append(r.events, store.Event{Seq: int64(len(r.events) + 1), TS: at, RunID: run, Kind: kind,
		Data: json.RawMessage(data)})
}

// apply adds a revision of a package, active from at.
func (r *release) apply(at time.Time, hash string) {
	id := store.RevisionID(len(r.revisions) + 1)
	r.revisions = append(r.revisions, store.Revision{ID: id, PackageHash: hash, AppliedAt: at})
	r.event(at, "", store.EventRevisionApplied, fmt.Sprintf(`{"revision":%d}`, id))
	r.active = id
}

// rollback makes a revision active again at a time.
func (r *release) rollback(at time.Time, to store.RevisionID) {
	r.event(at, "", store.EventRolledBack, fmt.Sprintf(`{"revision":%d,"from":%d}`, to, r.active))
	r.active = to
}

// run adds a run of items scored at a cent each, then approved by a person, edited of them with an edit.
func (r *release) run(id string, rev store.RevisionID, at time.Time, items, edited int) {
	r.runs = append(r.runs, store.Run{Seq: int64(len(r.runs) + 1), ID: id, Pipeline: "shop", Revision: rev,
		Kind: store.RunKindTrigger, StartedAt: at, SettledAt: at.Add(time.Minute)})
	r.event(at, id, store.EventRunStarted, `{}`)
	for i := range items {
		for _, step := range []string{"score", "gate"} {
			r.ds = append(r.ds, store.Delivery{ID: fmt.Sprint(id, step, i), RunID: id, Step: step, ItemID: fmt.Sprint(id, i),
				State: store.DeliveryDone, CreatedAt: at, FinishedAt: at.Add(time.Minute)})
		}
		r.event(at, id, store.EventDeliveryDone, fmt.Sprintf(`{"deliveryId":"%sscore%d","step":"score",
			"outputs":1,"costUsd":0.01}`, id, i))
		edit := "[]"
		if i < edited {
			edit = `["/score"]`
		}
		r.event(at, id, store.EventReviewDecided, fmt.Sprintf(`{"deliveryId":"%sgate%d","step":"gate",
			"decision":"approve","reviewer":"person","edited":%s}`, id, i, edit))
	}
}

// Golden outcomes of a lessons proposal: with one edit in eight after it, within a tenth of the prediction, it is
// met; with three it is missed, and raises a missedEffect, which goes once another revision is active. An outcome is
// recorded once: a later pass keeps it.
func TestGoldenOutcomes(t *testing.T) {
	p, err := pipeline.Parse([]byte(shop))
	if err != nil {
		t.Fatal(err)
	}
	var out []any
	for _, edited := range []int{1, 3} {
		r := newRelease(edited)
		for _, at := range []time.Time{now, now.Add(time.Hour)} {
			if err := Project(t.Context(), r, p, at, Config{}); err != nil {
				t.Fatal(err)
			}
		}
		var raised []goldenInsight
		for _, in := range r.recorded.Insights {
			if in.Kind == pipeline.InsightMissedEffect {
				raised = append(raised, goldenInsight{ID: in.ID, Kind: in.Kind, Scope: in.Scope, Severity: in.Severity,
					Window: [2]time.Time{in.WindowStart, in.WindowEnd}, Summary: Summary(in), Evidence: in.Evidence})
			}
		}
		out = append(out, map[string]any{"outcome": r.proposals[0].Outcome, "missedEffect": raised})
		r.active = 1
		if err := Project(t.Context(), r, p, now, Config{}); err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(r.recorded.Insights, func(in store.Insight) bool {
			return in.Kind == pipeline.InsightMissedEffect
		}) {
			t.Error("a missedEffect is still found once another revision is active")
		}
	}
	body, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "outcomes.json", append(body, '\n'))
}

// What keeps an outcome from a verdict, each from a release that would be met.
func TestInconclusiveOutcomes(t *testing.T) {
	const pending = "pending"
	beforeLast := appliedAt.Add(270 * time.Minute) // the last run after started at five hours
	for name, tt := range map[string]struct {
		change func(r *release)
		want   store.OutcomeReason
	}{
		"met": {func(*release) {}, ""},
		"too few runs yet": {func(r *release) {
			r.runs = slices.DeleteFunc(r.runs, func(x store.Run) bool { return x.ID == "a4" })
		}, pending},
		"a run not settled":           {func(r *release) { r.runs[len(r.runs)-1].SettledAt = time.Time{} }, pending},
		"a replay run does not count": {func(r *release) { r.runs[len(r.runs)-1].Kind = store.RunKindReplay }, pending},
		"never applied":               {func(r *release) { r.events = r.events[1:] }, pending},
		"a cancelled run":             {func(r *release) { r.runs[len(r.runs)-1].State = store.RunCancelled }, pending},
		"an empty run": {func(r *release) {
			r.ds = slices.DeleteFunc(r.ds, func(x store.Delivery) bool { return x.RunID == "a4" })
		}, pending},
		"seven days passed": {func(r *release) {
			r.runs = slices.DeleteFunc(r.runs, func(x store.Run) bool { return x.Revision == 2 && x.ID != "a0" })
			r.events[0].TS = now.Add(-measureWithin)
		}, store.OutcomeTooFewItems},
		"rolled back": {func(r *release) {
			r.rollback(beforeLast, 1)
			r.runs[len(r.runs)-1].Revision = 1
		}, store.OutcomeRolledBack},
		"rolled back, then another change applied": {func(r *release) {
			r.rollback(beforeLast.Add(-time.Minute), 1)
			r.apply(beforeLast, "another")
			r.runs[len(r.runs)-1].Revision = 3
		}, store.OutcomeRolledBack},
		"rolled back, then forward again": {func(r *release) {
			r.rollback(beforeLast.Add(-time.Minute), 1)
			r.rollback(beforeLast, 2)
		}, store.OutcomeRolledBack},
		"the old package applied again, then another": {func(r *release) {
			r.apply(beforeLast.Add(-time.Minute), "base")
			r.apply(beforeLast, "another")
			r.runs[len(r.runs)-1].Revision = 4
		}, store.OutcomeRolledBack},
		"a later revision carries it": {func(r *release) {
			r.apply(beforeLast, "next")
			r.runs[len(r.runs)-1].Revision = 3
		}, ""},
		"rolled back to a revision carrying it": {func(r *release) {
			r.apply(beforeLast.Add(-time.Minute), "next")
			r.rollback(beforeLast, 2)
		}, ""},
		"its application expired": {func(r *release) { r.events = r.events[2:] }, store.OutcomeHistoryExpired},
		"events expired": {func(r *release) {
			r.events = slices.DeleteFunc(r.events, func(ev store.Event) bool {
				return ev.RunID == "b0" && ev.Kind == store.EventRunStarted
			})
		}, store.OutcomeHistoryExpired},
		"no insight":      {func(r *release) { r.proposals[0].Insights = nil }, store.OutcomeNoInsight},
		"no insight held": {func(r *release) { r.insights = nil }, store.OutcomeNoInsight},
		"no figure":       {func(r *release) { r.insights[0].Kind = pipeline.InsightUnschedulable }, store.OutcomeNoFigure},
		"no rule changed": {func(r *release) { r.proposals[0].Kind = store.ProposalConfig }, store.OutcomeNoFigure},
		"no run before": {func(r *release) {
			r.runs = slices.DeleteFunc(r.runs, func(x store.Run) bool { return x.Revision == 1 })
		}, store.OutcomeTooFewItems},
		"another package before": {func(r *release) { r.revisions[0].PackageHash = "other" }, store.OutcomeTooFewItems},
		"no review":              {func(r *release) { r.insights[0].Scope = "elsewhere" }, pending},
		"nothing to improve": {func(r *release) {
			for i, ev := range r.events {
				if ev.TS.Before(appliedAt) {
					r.events[i].Data = bytes.Replace(ev.Data, []byte(`"/score"`), nil, 1)
				}
			}
		}, store.OutcomeNothingToImprove},
	} {
		r := newRelease(1)
		tt.change(r)
		if _, err := measure(t.Context(), r, "shop", now, Config{}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		o := r.proposals[0].Outcome
		switch {
		case o == nil:
			if tt.want != pending {
				t.Errorf("%s: not measured, want %q", name, tt.want)
			}
		case o.Reason != tt.want || (o.Verdict == store.OutcomeMet) != (tt.want == ""):
			t.Errorf("%s: %s %q, want %q", name, o.Verdict, o.Reason, tt.want)
		}
	}
}

// Which runs stand on each side: the first to settle after the first application, whatever their start, and the latest
// before it on its parent's package, of the same kinds; never one unsettled, cancelled, replayed or that did not
// reach the step. Each run left out has other edits, so counting it, or taking another, changes a figure. More runs
// are taken when the first measure too few items.
func TestOutcomeRuns(t *testing.T) {
	at := func(h float64) time.Time { return appliedAt.Add(time.Duration(h * float64(time.Hour))) }
	r := newRelease(0)
	r.events, r.runs, r.ds = nil, nil, nil
	r.revisions = []store.Revision{{ID: 1, PackageHash: "base", AppliedAt: at(-48)},
		{ID: 2, PackageHash: "other", AppliedAt: at(-3.6)}, {ID: 3, PackageHash: "patched", AppliedAt: at(0)},
		{ID: 4, PackageHash: "again", AppliedAt: at(2.5)}}
	r.active = 4
	r.event(at(0), "", store.EventProposalApplied, `{"id":"pr_1","revision":3,"packageHash":"patched","parent":"base"}`)
	r.event(at(2.5), "", store.EventProposalApplied, `{"id":"pr_1","revision":4,"packageHash":"again","parent":"base"}`)
	for _, x := range []struct {
		id     string
		rev    store.RevisionID
		start  float64
		items  int
		edited int
		change func(*store.Run)
	}{
		{"older", 1, -5, 8, 8, nil},
		{"b1", 1, -4, 8, 4, nil},
		{"other", 2, -3.5, 8, 0, nil},
		{"b2", 1, -3, 8, 4, nil},
		{"import", 1, -2, 8, 0, func(x *store.Run) { x.Kind = store.RunKindImport }},
		{"unsettled", 1, -1, 8, 0, func(x *store.Run) { x.SettledAt = time.Time{} }},
		{"cancelled", 1, -0.9, 8, 0, func(x *store.Run) { x.State = store.RunCancelled }},
		{"empty", 1, -0.8, 0, 0, nil},
		{"slow", 3, 1, 8, 8, func(x *store.Run) { x.SettledAt = at(10) }},
		{"a-empty", 3, 1.2, 0, 0, nil},
		{"a-cancelled", 3, 1.3, 8, 8, func(x *store.Run) { x.State = store.RunCancelled }},
		{"a-replay", 3, 1.4, 8, 8, func(x *store.Run) { x.Kind = store.RunKindReplay }},
		{"a-unsettled", 3, 1.5, 8, 8, func(x *store.Run) { x.SettledAt = time.Time{} }},
		{"a1", 3, 2, 8, 1, nil},
		{"a2", 4, 3, 8, 1, nil},
		{"a-late", 4, 5, 8, 8, nil},
	} {
		r.run(x.id, x.rev, at(x.start), x.items, x.edited)
		if x.change != nil {
			x.change(&r.runs[len(r.runs)-1])
		}
	}
	for _, tt := range []struct {
		minItems, runs int
		before, after  float64
	}{{16, 2, 0.5, 0.125}, {17, 3, 0.667, 0.417}} {
		r.proposals[0].Outcome = nil
		if _, err := measure(t.Context(), r, "shop", now, Config{MeasureRuns: 2, MeasureMinItems: tt.minItems}); err != nil {
			t.Fatal(err)
		}
		o := r.proposals[0].Outcome
		if o == nil || o.Before.Runs != tt.runs || o.After.Runs != tt.runs || *o.Before.Figure != tt.before ||
			*o.After.Figure != tt.after {
			t.Errorf("at least %d items: outcome %+v, want %+v", tt.minItems, o, tt)
		}
	}
	r.proposals[0].Outcome = nil
	if _, err := measure(t.Context(), r, "shop", now, Config{MeasureRuns: 2, MeasureMinItems: 100}); err != nil ||
		r.proposals[0].Outcome != nil {
		t.Errorf("measured over too few items within the week: %+v, %v", r.proposals[0].Outcome, err)
	}
}

// A proposal measured only after its rollback keeps its verdict, and raises nothing: the active revision lacks it.
func TestMissedAfterRollback(t *testing.T) {
	r := newRelease(3)
	r.rollback(now.Add(-time.Hour), 1)
	missed, err := measure(t.Context(), r, "shop", now, Config{})
	if o := r.proposals[0].Outcome; err != nil || o == nil || o.Verdict != store.OutcomeMissed || o.Revision != 2 ||
		len(missed) != 0 {
		t.Fatalf("outcome %+v, missed %v, %v", o, missed, err)
	}
}

// A proposal that cannot be measured is logged: the next one is measured all the same.
func TestMeasureCarriesOn(t *testing.T) {
	r := newRelease(1)
	broken := r.proposals[0]
	broken.ID, broken.Kind = "pr_0", store.ProposalConfig
	r.proposals = []store.Proposal{broken, r.proposals[0]}
	r.revisions[0].PipelineJSON = []byte("{")
	r.event(appliedAt, "", store.EventProposalApplied,
		`{"id":"pr_0","revision":2,"packageHash":"patched","parent":"base"}`)
	var log bytes.Buffer
	if _, err := measure(t.Context(), r, "shop", now, Config{Logger: slog.New(slog.NewTextHandler(&log, nil))}); err != nil {
		t.Fatal(err)
	}
	if r.proposals[0].Outcome != nil || r.proposals[1].Outcome == nil || !strings.Contains(log.String(), "proposal=pr_0") {
		t.Errorf("outcomes %v, %v; log %s", r.proposals[0].Outcome, r.proposals[1].Outcome, &log)
	}
}

// A figure means in an outcome what it means in its insight: over the same window, both are equal.
func TestFiguresAreTheInsights(t *testing.T) {
	s := shared(t)
	shopData, err := Load(s.ctx, s.st, "shop", now, Config{})
	if err != nil {
		t.Fatal(err)
	}
	drifting := newHistory("drift", nil)
	for i := range 8 {
		agreed := float64(min(i, 1))
		drifting.Audits = append(drifting.Audits, AuditOutcome{TS: now, Step: "score", Agreement: &agreed})
	}
	checked := map[string]bool{}
	for _, d := range []*Data{shopData, estate().Data, tidy().Data, drifting.Data} {
		for _, in := range Compute(d, Kinds) {
			var ev map[string]any
			if err := json.Unmarshal(in.Evidence, &ev); err != nil {
				t.Fatal(err)
			}
			for _, name := range map[string][]string{
				pipeline.InsightSlowStep: {figureP95}, pipeline.InsightFailureCluster: {figureRate},
				pipeline.InsightCost: {figureCostPerOutput}, pipeline.InsightWaste: {figureWasteShare},
				pipeline.InsightDrift:         {figureDisagreement},
				pipeline.InsightReviewPattern: {figureEditRate, figureRejectionRate, figureIntervention},
			}[in.Kind] {
				got, items := d.figure(name, in)
				if want, ok := ev[name].(float64); !ok || got == nil || *got != want || items == 0 {
					t.Errorf("%s %s of %s: %v over %d items, the insight says %v", d.Pipeline, name, in.Scope, got, items, ev[name])
				}
				checked[name] = true
			}
		}
	}
	if len(checked) != 8 {
		t.Errorf("figures checked: %v", checked)
	}
	// The two figures no evidence spells: the deterministic cluster killed one of the six scored, a tidy rating costs
	// five cents, and the fallback answered none of a step's four deliveries but one.
	dead := 0.0
	for _, in := range failureClusters(shopData) {
		if v, _ := shopData.figure(figureDeadShare, in); v != nil && in.Scope == "score" {
			dead = max(dead, *v)
		}
	}
	perDelivery, _ := tidy().figure(figureCostPerDelivery, store.Insight{Scope: "rate"})
	covered := &Data{Deliveries: []store.Delivery{{State: store.DeliveryDone}, {State: store.DeliveryDone},
		{State: store.DeliveryDone}, {State: store.DeliveryDone, Fallback: true}, {State: store.DeliveryDead}}}
	if c := covered.coverage(""); dead == 0 || perDelivery == nil || *perDelivery != 0.05 || c == nil || *c != 0.75 {
		t.Errorf("dead share %v, cost per delivery %v, coverage %v", dead, perDelivery, c)
	}
}

// The prediction scales the before figure by the change the validation measured, per figure; there is none without a
// measure there, or when it foresaw no improvement.
func TestPredicted(t *testing.T) {
	const report = `{"backtest":{"report":{"before":{"reviewed":10,"reviewAgreement":0.6},"after":{"reviewed":10,
		"reviewAgreement":0.9},"steps":[{"step":"score","before":{"ran":10,"failureRate":0.4,"costUsd":1,"latencyMs":100},
		"after":{"ran":20,"failureRate":0.1,"costUsd":1,"latencyMs":100}}]}},
		"distill":{"agentCostUsd":4,"agentCostSavedUsd":3}}`
	none := -1.0
	for _, tt := range []struct {
		report, figure, step string
		want                 float64
	}{
		{report, figureEditRate, "gate", 2},
		{report, figureDeadShare, "score", 2},
		{report, figureCostPerOutput, "score", 4},
		{report, figureCostPerDelivery, "score", 2},
		{report, figureP95, "score", none}, // no faster
		{report, figureDeadShare, "elsewhere", none},
		{report, figureIntervention, "gate", none},
		{`{"backtest":{"skipped":"check failed"}}`, figureEditRate, "gate", none},
		{`null`, figureCostPerDelivery, "score", none},
	} {
		before := 8.0
		got := predicted([]byte(tt.report), tt.figure, tt.step, &before)
		if (got == nil) != (tt.want == none) || got != nil && *got != tt.want {
			t.Errorf("%s of %s = %v, want %v", tt.figure, tt.step, got, tt.want)
		}
	}
	if predicted([]byte(report), figureEditRate, "gate", nil) != nil {
		t.Error("a prediction without a before figure")
	}
}

// The verdict with and without a prediction, at its boundaries.
func TestVerdict(t *testing.T) {
	half := 0.5
	for _, tt := range []struct {
		before, after float64
		predicted     *float64
		items         int
		want          store.OutcomeVerdict
	}{
		{1, 0.6, &half, 20, store.OutcomeMet}, // a tenth of the before figure from the prediction
		{1, 0.61, &half, 20, store.OutcomeMissed},
		{1, 0.99, nil, 20, store.OutcomeMet},
		{1, 1, nil, 20, store.OutcomeMissed},
		{1, 0, &half, 19, store.OutcomeInconclusive},
		{0, 0, nil, 20, store.OutcomeInconclusive},
	} {
		got, _ := verdictOf(store.OutcomeSide{Figure: &tt.before, Items: 20},
			store.OutcomeSide{Figure: &tt.after, Items: tt.items}, tt.predicted, 20)
		if got != tt.want {
			t.Errorf("%v to %v over %d items = %s, want %s", tt.before, tt.after, tt.items, got, tt.want)
		}
	}
}

// A config proposal on a reviewPattern is judged on the interventions only when it changed the step's autoApprove
// rule: new reason codes spare no review.
func TestAutoApproveFigure(t *testing.T) {
	revision := func(id store.RevisionID, hash, config string) store.Revision {
		return store.Revision{ID: id, PackageHash: hash, PipelineJSON: []byte(
			`{"name":"shop","steps":{"gate":{"action":"review","config":{` + config + `}}}}`)}
	}
	in := store.Insight{Kind: pipeline.InsightReviewPattern, Scope: "gate"}
	for config, want := range map[string]string{
		`"autoApprove":"item.score > 4"`: figureIntervention, `"reasons":["price"]`: "",
	} {
		got, err := figureOf(in, store.ProposalConfig, application{Parent: "base", PackageHash: "patched"},
			[]store.Revision{revision(2, "patched", config), revision(1, "base", "")})
		if err != nil || got != want {
			t.Errorf("%s: figure %q, %v; want %q", config, got, err, want)
		}
	}
}
