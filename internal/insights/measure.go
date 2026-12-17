package insights

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/monolithiclab/millstream/internal/pipeline"
	"github.com/monolithiclab/millstream/internal/store"
)

// Measuring after release (spec section 11.3): once enough runs settled on a revision carrying an applied proposal,
// the figure of the insight it answered is computed over them and over as many runs before the application, by the
// functions that compute the insight, and compared with what the proposal's validation predicted. The outcome is
// recorded with the proposal, once; a missed one is a missedEffect insight while the same revision stays active.

const (
	// DefaultMeasureRuns is improve.measure.runs' default, DefaultMeasureMinItems improve.measure.minItems'.
	DefaultMeasureRuns     = 5
	DefaultMeasureMinItems = 20
	// measureWithin is how long after its application a proposal is measured on the runs there are.
	measureWithin = 7 * 24 * time.Hour
	// measureTolerance is the share of the before figure by which the after one may miss the prediction: a live
	// figure never lands on it exactly.
	measureTolerance = 0.1
	// runPage is how many runs one read returns.
	runPage = 200
)

// The figures an outcome is judged on (spec section 11.3), named as in their insights' evidence where it holds them.
// Lower is better for each.
const (
	figureP95             = "p95Seconds"
	figureDeadShare       = "deadShare"
	figureRate            = "rate"
	figureCostPerOutput   = "costPerOutput"
	figureEditRate        = "editRate"
	figureRejectionRate   = "rejectionRate"
	figureIntervention    = "interventionRate"
	figureWasteShare      = "wasteShare"
	figureDisagreement    = "disagreementShare"
	figureCostPerDelivery = "costPerDelivery"
)

// application is a proposal's first proposalApplied event.
type application struct {
	at          time.Time
	ID          string           `json:"id"`
	Revision    store.RevisionID `json:"revision"`
	PackageHash string           `json:"packageHash"`
	Parent      string           `json:"parent"`
}

// measure records the outcome of each applied proposal of a pipeline that is due and has none, and returns the
// proposals that missed their prediction under the revision still active.
func measure(ctx context.Context, st store.Store, pipelineName string, now time.Time, cfg Config) ([]store.Proposal,
	error,
) {
	ps, err := st.Proposals(ctx, store.ProposalFilter{Pipeline: pipelineName, State: store.ProposalAccepted})
	if err != nil || len(ps) == 0 {
		return nil, err
	}
	m := measurer{st: st, pipeline: pipelineName, now: now, runs: cmp.Or(cfg.MeasureRuns, DefaultMeasureRuns),
		minItems: cmp.Or(cfg.MeasureMinItems, DefaultMeasureMinItems)}
	if m.active, err = st.ActiveRevision(ctx, pipelineName); err != nil {
		return nil, err
	}
	var applied map[string]application
	if slices.ContainsFunc(ps, func(p store.Proposal) bool { return p.Outcome == nil }) {
		if applied, err = m.applications(ctx); err != nil {
			return nil, err
		}
	}
	var missed []store.Proposal
	for _, p := range ps {
		if a, ok := applied[p.ID]; ok && p.Outcome == nil {
			if p.Outcome, err = m.outcome(ctx, p, a); err != nil {
				return nil, fmt.Errorf("proposal %s: %w", p.ID, err)
			}
			if p.Outcome != nil {
				if err := st.RecordOutcome(ctx, p.ID, *p.Outcome); err != nil {
					return nil, err
				}
			}
		}
		if o := p.Outcome; o != nil && o.Verdict == store.OutcomeMissed && o.Revision == m.active {
			missed = append(missed, p)
		}
	}
	return missed, nil
}

// measurer measures the applied proposals of one pipeline at one instant.
type measurer struct {
	st             store.Store
	pipeline       string
	now            time.Time
	runs, minItems int
	active         store.RevisionID
}

// applications reads the first application of each proposal, by proposal.
func (m measurer) applications(ctx context.Context) (map[string]application, error) {
	evs, err := m.st.PipelineEvents(ctx, store.EventFilter{Pipeline: m.pipeline,
		Kinds: []string{store.EventProposalApplied}})
	if err != nil {
		return nil, err
	}
	out := map[string]application{}
	for _, ev := range evs {
		a := application{at: ev.TS}
		if err := json.Unmarshal(ev.Data, &a); err != nil {
			return nil, fmt.Errorf("event %d: %w", ev.Seq, err)
		}
		if _, ok := out[a.ID]; !ok {
			out[a.ID] = a
		}
	}
	return out, nil
}

// outcome measures an applied proposal, or returns nil while it is too early: fewer than m.runs runs settled since,
// within measureWithin, and the proposal is still in place.
func (m measurer) outcome(ctx context.Context, p store.Proposal, a application) (*store.Outcome, error) {
	revisions, err := m.st.Revisions(ctx, m.pipeline)
	if err != nil {
		return nil, err
	}
	carries := carriers(revisions, a)
	after, err := m.runsAfter(ctx, a, carries)
	if err != nil {
		return nil, err
	}
	var rolledBack store.OutcomeReason
	switch {
	case len(after) >= m.runs:
	case !carries[m.active]:
		rolledBack = store.OutcomeRolledBack
	case m.now.Before(a.at.Add(measureWithin)):
		return nil, nil //nolint:nilnil // not due yet is neither an outcome nor an error
	}
	before, err := m.runsBefore(ctx, a, after)
	if err != nil {
		return nil, err
	}
	o := &store.Outcome{Verdict: store.OutcomeInconclusive, Revision: m.active, MeasuredAt: m.now,
		Before: store.OutcomeSide{Runs: len(before)}, After: store.OutcomeSide{Runs: len(after)}}
	in, figure, reason, err := m.judge(ctx, p, a, revisions)
	if err != nil {
		return nil, err
	}
	o.Insight, o.Step, o.Figure = in.ID, in.Scope, figure
	bd, err := m.side(ctx, before, figure)
	if err != nil {
		return nil, err
	}
	ad, err := m.side(ctx, after, figure)
	if err != nil {
		return nil, err
	}
	if bd == nil || ad == nil {
		o.Reason = cmp.Or(rolledBack, store.OutcomeHistoryExpired)
		return o, nil
	}
	if figure != "" {
		o.Before.Figure, o.Before.Items = bd.figure(figure, in)
		if figure == figureDeadShare && zero(o.Before.Figure) { // a flaky cluster: every delivery recovered
			o.Figure, figure = figureRate, figureRate
			o.Before.Figure, o.Before.Items = bd.figure(figure, in)
		}
		o.After.Figure, o.After.Items = ad.figure(figure, in)
		o.Predicted = predicted(p.Report, figure, in.Scope, o.Before.Figure)
	}
	bd.totals(&o.Before)
	ad.totals(&o.After)
	if p.Kind == store.ProposalDistill && len(p.Steps) > 0 { // it changes one step (section 11.5)
		o.After.Coverage = ad.coverage(p.Steps[0])
	}
	if o.Reason = cmp.Or(rolledBack, reason); o.Reason == "" {
		o.Verdict, o.Reason = verdictOf(o.Before, o.After, o.Predicted, m.minItems)
	}
	return o, nil
}

// carriers are the revisions carrying an applied proposal: the one that applied it, and the later ones, but for a
// package the pipeline had before the application, which a rollback or a new apply of it brings back.
func carriers(revisions []store.Revision, a application) map[store.RevisionID]bool {
	earlier := map[string]bool{}
	for _, r := range revisions {
		if r.ID < a.Revision {
			earlier[r.PackageHash] = true
		}
	}
	out := map[store.RevisionID]bool{}
	for _, r := range revisions {
		out[r.ID] = r.ID >= a.Revision && (r.PackageHash == a.PackageHash || !earlier[r.PackageHash])
	}
	return out
}

// runsAfter returns the first m.runs runs settled on a revision carrying the proposal, in the order they settled.
// Replay runs are left out of both sides: they pick their items.
func (m measurer) runsAfter(ctx context.Context, a application, carries map[store.RevisionID]bool) ([]store.Run,
	error,
) {
	var out []store.Run
	err := m.eachRun(ctx, store.RunPosition{}, func(r store.Run) bool {
		if !r.SettledAt.IsZero() && r.Kind != store.RunKindReplay && carries[r.Revision] {
			out = append(out, r)
		}
		return !r.StartedAt.Before(a.at)
	})
	slices.SortStableFunc(out, func(x, y store.Run) int { return x.SettledAt.Compare(y.SettledAt) })
	return out[:min(len(out), m.runs)], err
}

// runsBefore returns as many runs as after holds, of its kinds: the latest settled ones started before the application.
func (m measurer) runsBefore(ctx context.Context, a application, after []store.Run) ([]store.Run, error) {
	if len(after) == 0 {
		return nil, nil
	}
	var out []store.Run
	err := m.eachRun(ctx, store.RunPosition{StartedAt: a.at, Seq: 1}, func(r store.Run) bool {
		if !r.SettledAt.IsZero() && slices.ContainsFunc(after, func(x store.Run) bool { return x.Kind == r.Kind }) {
			out = append(out, r)
		}
		return len(out) < len(after)
	})
	return out, err
}

// eachRun calls keep with the pipeline's runs after pos, newest first, until it returns false.
func (m measurer) eachRun(ctx context.Context, pos store.RunPosition, keep func(store.Run) bool) error {
	for {
		runs, err := m.st.Runs(ctx, store.RunFilter{Pipeline: m.pipeline, After: pos, Limit: runPage})
		if err != nil {
			return err
		}
		for _, r := range runs {
			if !keep(r) {
				return nil
			}
			pos = store.RunPosition{StartedAt: r.StartedAt, Seq: r.Seq}
		}
		if len(runs) < runPage {
			return nil
		}
	}
}

// judge picks the insight a proposal is judged on and its figure: the first it answers, in its order, that the
// deployment holds and that has one; else why there is none.
func (m measurer) judge(ctx context.Context, p store.Proposal, a application, revisions []store.Revision) (
	in store.Insight, figure string, reason store.OutcomeReason, err error,
) {
	reason = store.OutcomeNoInsight
	if len(p.Insights) == 0 {
		return in, "", reason, nil
	}
	held, err := m.st.Insights(ctx, store.InsightFilter{Pipeline: m.pipeline})
	if err != nil {
		return in, "", "", err
	}
	for _, id := range p.Insights {
		i := slices.IndexFunc(held, func(x store.Insight) bool { return x.ID == id })
		if i < 0 {
			continue
		}
		reason = store.OutcomeNoFigure
		if figure, err = figureOf(held[i], p.Kind, a, revisions); err != nil {
			return in, "", "", err
		}
		if figure != "" {
			return held[i], figure, "", nil
		}
	}
	return in, "", reason, nil
}

// figureOf names the figure that says whether a proposal of a kind answered an insight (the table of spec section
// 11.3), empty when none does.
func figureOf(in store.Insight, kind store.ProposalKind, a application, revisions []store.Revision) (string, error) {
	switch in.Kind {
	case pipeline.InsightSlowStep:
		return figureP95, nil
	case pipeline.InsightFailureCluster:
		return figureDeadShare, nil
	case pipeline.InsightCost:
		return figureCostPerOutput, nil
	case pipeline.InsightWaste:
		return figureWasteShare, nil
	case pipeline.InsightDrift:
		return figureDisagreement, nil
	case pipeline.InsightDistillable:
		return figureCostPerDelivery, nil
	case pipeline.InsightReviewPattern:
		switch kind {
		case store.ProposalLessons:
			return figureEditRate, nil
		case store.ProposalTopology:
			return figureRejectionRate, nil
		case store.ProposalConfig: // an autoApprove rule spares reviews; new reason codes change no figure
			changed, err := autoApproveChanged(in.Scope, a, revisions)
			if err != nil || !changed {
				return "", err
			}
			return figureIntervention, nil
		case store.ProposalDistill:
		}
	}
	return "", nil
}

// autoApproveChanged reports whether an application changed a review step's autoApprove rule.
func autoApproveChanged(step string, a application, revisions []store.Revision) (bool, error) {
	var rules [2]any
	for _, r := range revisions {
		for i, hash := range []string{a.Parent, a.PackageHash} {
			if r.PackageHash != hash {
				continue
			}
			p, err := r.Decode()
			if err != nil {
				return false, err
			}
			rules[i] = p.Steps[step].Config["autoApprove"]
		}
	}
	return !reflect.DeepEqual(rules[0], rules[1]), nil
}

// side reads what the figures of a set of runs are computed from, the runs being the whole window; nil when
// retention deleted events of one of them: it deletes the oldest first, so a run whose first event is held is whole.
// Deliveries, audits and the items' lineage outlive their payloads, which no figure reads.
func (m measurer) side(ctx context.Context, runs []store.Run, figure string) (*Data, error) {
	d := &Data{Pipeline: m.pipeline, Now: m.now, start: m.now}
	for _, r := range runs {
		if r.StartedAt.Before(d.start) {
			d.start = r.StartedAt
		}
		f := store.EventFilter{Pipeline: m.pipeline, RunID: r.ID, Kinds: []string{store.EventRunStarted}}
		started, err := m.st.PipelineEvents(ctx, f)
		if err != nil || len(started) == 0 {
			return nil, err
		}
		attempts, _, err := readAttempts(ctx, m.st, f)
		if err != nil {
			return nil, err
		}
		decisions, _, err := readReviews(ctx, m.st, f)
		if err != nil {
			return nil, err
		}
		deliveries, err := m.st.Deliveries(ctx, store.DeliveryFilter{Pipeline: m.pipeline, RunID: r.ID})
		if err != nil {
			return nil, err
		}
		d.Attempts, d.Decisions = append(d.Attempts, attempts...), append(d.Decisions, decisions...)
		d.Deliveries = append(d.Deliveries, deliveries...)
		if figure != figureDisagreement {
			continue
		}
		audits, err := m.st.Audits(ctx, store.AuditFilter{Pipeline: m.pipeline, RunID: r.ID})
		if err != nil {
			return nil, err
		}
		for _, x := range audits {
			if !x.FinishedAt.IsZero() {
				d.Audits = append(d.Audits, AuditOutcome{TS: x.FinishedAt, Step: x.Step, ItemID: x.ItemID,
					State: string(x.State), Agreement: x.Agreement})
			}
		}
	}
	if figure == figureWasteShare {
		return d, d.loadLineage(ctx, m.st)
	}
	return d, nil
}

// figure computes a figure of insight in over d's window, nil when it has nothing to be measured over, and how many
// items it is measured over.
func (d *Data) figure(name string, in store.Insight) (*float64, int) {
	step := in.Scope
	switch name {
	case figureP95:
		window, _ := d.latencies()
		if len(window[step]) == 0 {
			return nil, 0
		}
		v := seconds(Percentile(window[step], 0.95))
		return &v, len(window[step])
	case figureDeadShare, figureRate:
		n := d.delivered(step)
		if n == 0 {
			return nil, 0
		}
		var ev struct {
			Rate float64 `json:"rate"`
			Dead int     `json:"dead"`
		}
		found := failureClusters(d)
		if i := slices.IndexFunc(found, func(x store.Insight) bool { return x.ID == in.ID }); i >= 0 {
			_ = json.Unmarshal(found[i].Evidence, &ev) // just encoded; no cluster: no such failure
		}
		if name == figureRate {
			return &ev.Rate, n
		}
		return share(ev.Dead, n), n
	case figureCostPerOutput:
		window, _ := d.spends()
		if s := window[step]; s != nil {
			return s.perOutput(), s.outputs
		}
	case figureEditRate, figureRejectionRate, figureIntervention:
		s := d.reviews()[step]
		switch {
		case s == nil:
		case name == figureEditRate:
			return s.editRate(), s.approved
		case name == figureRejectionRate:
			return s.rejectionRate(), s.decisions()
		default:
			return s.interventionRate(), s.items()
		}
	case figureWasteShare:
		w := d.wasted()[step]
		if w == nil {
			w = &waste{}
		}
		return w.share(d.stepCosts()[step]), d.delivered(step)
	case figureDisagreement:
		if t := d.audited()[step]; t != nil {
			return share(t.disagreed, t.judged()), t.judged()
		}
	case figureCostPerDelivery:
		if _, n, cost := d.agentLoad(step); n > 0 {
			v := round6(cost / float64(n))
			return &v, n
		}
	}
	return nil, 0
}

// delivered counts the deliveries of step in d.
func (d *Data) delivered(step string) int {
	n := 0
	for _, dl := range d.Deliveries {
		if dl.Step == step {
			n++
		}
	}
	return n
}

// totals sets the figures every outcome gives, over the whole pipeline: the cost insight's cost per approved item
// summed over the steps, and the reviewPattern's intervention rate over every review step.
func (d *Data) totals(s *store.OutcomeSide) {
	if approved := d.approvals(); approved > 0 {
		cost := 0.0
		window, _ := d.spends()
		for _, x := range window {
			cost += x.cost
		}
		v := round6(cost / float64(approved))
		s.CostPerApprovedItem = &v
	}
	people, items := 0, 0
	for _, r := range d.reviews() {
		people += r.approved + r.rejected
		items += r.items()
	}
	s.InterventionRate = share(people, items)
}

// coverage is the share of a step's done deliveries its primary action answered itself (spec section 11.5).
func (d *Data) coverage(step string) *float64 {
	primary, done := 0, 0
	for _, dl := range d.Deliveries {
		if dl.Step != step || dl.State != store.DeliveryDone {
			continue
		}
		done++
		if !dl.Fallback {
			primary++
		}
	}
	return share(primary, done)
}

// predicted is a figure's value after the change according to the proposal's validation report: the before figure
// scaled by the relative change the backtest measured in its own replays, or a distill's holdout, since a replay's
// absolute latency or cost is not a live run's. It is nil without a measure there, or when the validation foresaw no
// improvement.
func predicted(report json.RawMessage, figure, step string, before *float64) *float64 {
	if before == nil {
		return nil
	}
	type metrics struct {
		Reviewed        int     `json:"reviewed"`
		ReviewAgreement float64 `json:"reviewAgreement"`
		Ran             int     `json:"ran"`
		FailureRate     float64 `json:"failureRate"`
		CostUSD         float64 `json:"costUsd"`
		LatencyMs       float64 `json:"latencyMs"`
	}
	type replays struct {
		Step   string  `json:"step"`
		Before metrics `json:"before"`
		After  metrics `json:"after"`
	}
	var r struct {
		Backtest struct {
			Report struct {
				replays
				Steps []replays `json:"steps"`
			} `json:"report"`
		} `json:"backtest"`
		Distill struct {
			Cost  float64 `json:"agentCostUsd"`
			Saved float64 `json:"agentCostSavedUsd"`
		} `json:"distill"`
	}
	if json.Unmarshal(report, &r) != nil {
		return nil
	}
	var was, is float64
	switch figure {
	case figureEditRate, figureRejectionRate: // what reviewers corrected and the replay still gets wrong
		if b, a := r.Backtest.Report.Before, r.Backtest.Report.After; b.Reviewed > 0 && a.Reviewed > 0 {
			was, is = 1-b.ReviewAgreement, 1-a.ReviewAgreement
		}
	case figureCostPerDelivery:
		was, is = r.Distill.Cost, r.Distill.Cost-r.Distill.Saved
	case figureP95, figureDeadShare, figureCostPerOutput:
		i := slices.IndexFunc(r.Backtest.Report.Steps, func(s replays) bool { return s.Step == step })
		if i < 0 {
			return nil
		}
		b, a := r.Backtest.Report.Steps[i].Before, r.Backtest.Report.Steps[i].After
		switch {
		case b.Ran == 0 || a.Ran == 0:
		case figure == figureP95:
			was, is = b.LatencyMs, a.LatencyMs
		case figure == figureDeadShare:
			was, is = b.FailureRate, a.FailureRate
		default:
			was, is = b.CostUSD/float64(b.Ran), a.CostUSD/float64(a.Ran)
		}
	}
	if was <= 0 || is >= was {
		return nil
	}
	v := round6(*before * is / was)
	return &v
}

// verdictOf compares the two sides (spec section 11.3): met when the figure fell, and with a prediction to within
// measureTolerance of the before figure from it.
func verdictOf(before, after store.OutcomeSide, predicted *float64, minItems int) (store.OutcomeVerdict,
	store.OutcomeReason,
) {
	switch {
	case before.Figure == nil || after.Figure == nil || before.Items < minItems || after.Items < minItems:
		return store.OutcomeInconclusive, store.OutcomeTooFewItems
	case zero(before.Figure):
		return store.OutcomeInconclusive, store.OutcomeNothingToImprove
	}
	b, a := *before.Figure, *after.Figure
	if a < b && (predicted == nil || a <= *predicted+measureTolerance*b) {
		return store.OutcomeMet, ""
	}
	return store.OutcomeMissed, ""
}

func zero(v *float64) bool { return v != nil && *v == 0 }

// missedEffects are the applied proposals that missed their prediction, each a warning on the step judged, for
// people: no idea of the improve pipeline answers them.
func missedEffects(d *Data) []store.Insight {
	var out []store.Insight
	for _, p := range d.Missed {
		o := p.Outcome
		out = append(out, d.insight(pipeline.InsightMissedEffect, o.Step, SeverityWarning, map[string]any{
			"proposal": p.ID, "insight": o.Insight, "figure": o.Figure, "before": o.Before.Figure,
			"after": o.After.Figure, "predicted": o.Predicted, "measuredAt": o.MeasuredAt, "samples": []string{},
		}, p.ID))
	}
	return out
}
