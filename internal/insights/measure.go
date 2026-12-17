package insights

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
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
	seq         int64
	at          time.Time
	ID          string           `json:"id"`
	Revision    store.RevisionID `json:"revision"`
	PackageHash string           `json:"packageHash"`
	Parent      string           `json:"parent"`
}

// rollback is a rolledBack event: the revision it made active.
type rollback struct {
	seq int64
	at  time.Time
	to  store.RevisionID
}

// releases is what a pipeline's events and revisions say of its proposals' applications.
type releases struct {
	revisions []store.Revision
	// applied is each proposal's first application, by proposal.
	applied   map[string]application
	rollbacks []rollback
	// logged are the revisions whose application event is still held.
	logged map[store.RevisionID]bool
}

// expired reports whether a proposal without an application may have had one whose event retention deleted: another
// package was applied since its decision, by a revision without an event either.
func (r *releases) expired(p store.Proposal) bool {
	return slices.ContainsFunc(r.revisions, func(x store.Revision) bool {
		return x.AppliedAt.After(p.DecidedAt) && x.PackageHash != p.BaseRevision && !r.logged[x.ID]
	})
}

// carriage is how long the pipeline carried an applied proposal.
type carriage struct {
	revisions map[store.RevisionID]bool
	// ended is when it first stopped, zero when it has not: nothing applied later is taken to carry it again.
	ended time.Time
	// last is the latest of the revisions.
	last store.RevisionID
}

// carriage finds the revisions carrying an applied proposal: the one that applied it and the later ones, up to the
// first rollback to, or new application of, a package the pipeline had before the proposal's.
func (r *releases) carriage(a application) carriage {
	earlier := map[string]bool{}
	for _, x := range r.revisions {
		if x.ID < a.Revision && x.PackageHash != a.PackageHash {
			earlier[x.PackageHash] = true
		}
	}
	c := carriage{revisions: map[store.RevisionID]bool{}, last: a.Revision}
	without := map[store.RevisionID]bool{}
	end := func(at time.Time) {
		if c.ended.IsZero() || at.Before(c.ended) {
			c.ended = at
		}
	}
	for _, x := range r.revisions {
		without[x.ID] = x.ID < a.Revision || earlier[x.PackageHash]
		if without[x.ID] && x.ID > a.Revision {
			end(x.AppliedAt)
		}
	}
	for _, b := range r.rollbacks {
		if b.seq > a.seq && without[b.to] {
			end(b.at)
		}
	}
	for _, x := range r.revisions {
		if x.ID == a.Revision || !without[x.ID] && (c.ended.IsZero() || x.AppliedAt.Before(c.ended)) {
			c.revisions[x.ID] = true
			c.last = max(c.last, x.ID)
		}
	}
	return c
}

// carried reports whether a run ran with the proposal in place.
func (c carriage) carried(r store.Run) bool {
	return c.revisions[r.Revision] && (c.ended.IsZero() || !r.StartedAt.After(c.ended))
}

// measure records the outcome of each applied proposal of a pipeline that is due and has none, and returns the
// proposals that missed their prediction under the revision still active. One that cannot be measured is logged, and
// keeps neither the others nor the insights from being computed.
func measure(ctx context.Context, st store.Store, pipelineName string, now time.Time, cfg Config) ([]store.Proposal,
	error,
) {
	ps, err := st.Proposals(ctx, store.ProposalFilter{Pipeline: pipelineName, State: store.ProposalAccepted,
		ToMeasure: true})
	if err != nil || len(ps) == 0 {
		return nil, err
	}
	m := measurer{st: st, pipeline: pipelineName, now: now, runs: cmp.Or(cfg.MeasureRuns, DefaultMeasureRuns),
		minItems: cmp.Or(cfg.MeasureMinItems, DefaultMeasureMinItems)}
	if m.active, err = st.ActiveRevision(ctx, pipelineName); err != nil {
		return nil, err
	}
	var rel *releases
	if slices.ContainsFunc(ps, func(p store.Proposal) bool { return p.Outcome == nil }) {
		if rel, err = m.releases(ctx); err != nil {
			return nil, err
		}
	}
	var missed []store.Proposal
	for _, p := range ps {
		if p.Outcome == nil {
			if p.Outcome, err = m.record(ctx, p, rel); err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if cfg.Logger != nil {
					cfg.Logger.Error("measure a proposal", "pipeline", pipelineName, "proposal", p.ID, "error", err.Error())
				}
				continue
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

// releases reads the pipeline's revisions, with their applications and rollbacks.
func (m measurer) releases(ctx context.Context) (*releases, error) {
	revisions, err := m.st.Revisions(ctx, m.pipeline)
	if err != nil {
		return nil, err
	}
	evs, err := m.st.PipelineEvents(ctx, store.EventFilter{Pipeline: m.pipeline,
		Kinds: []string{store.EventProposalApplied, store.EventRolledBack, store.EventRevisionApplied}})
	if err != nil {
		return nil, err
	}
	out := &releases{revisions: revisions, applied: map[string]application{}, logged: map[store.RevisionID]bool{}}
	for _, ev := range evs {
		a := application{seq: ev.Seq, at: ev.TS}
		if err := json.Unmarshal(ev.Data, &a); err != nil {
			return nil, fmt.Errorf("event %d: %w", ev.Seq, err)
		}
		switch ev.Kind {
		case store.EventRolledBack:
			out.rollbacks = append(out.rollbacks, rollback{seq: ev.Seq, at: ev.TS, to: a.Revision})
		case store.EventRevisionApplied:
			out.logged[a.Revision] = true
		default:
			if _, ok := out.applied[a.ID]; !ok {
				out.applied[a.ID] = a
			}
		}
	}
	return out, nil
}

// record measures a proposal and records its outcome, nil while there is none: it was not applied, or it is too early.
func (m measurer) record(ctx context.Context, p store.Proposal, rel *releases) (*store.Outcome, error) {
	var o *store.Outcome
	if a, ok := rel.applied[p.ID]; ok {
		var err error
		if o, err = m.outcome(ctx, p, a, rel); err != nil {
			return nil, err
		}
	} else if rel.expired(p) {
		o = &store.Outcome{Verdict: store.OutcomeInconclusive, Reason: store.OutcomeHistoryExpired, Revision: m.active,
			MeasuredAt: m.now}
	}
	if o == nil {
		return nil, nil //nolint:nilnil // no outcome yet is not an error
	}
	return o, m.st.RecordOutcome(ctx, p.ID, *o)
}

// outcome measures an applied proposal, or returns nil while it is too early: m.runs runs measuring m.minItems items
// have not settled since, within measureWithin, and the proposal is still in place.
func (m measurer) outcome(ctx context.Context, p store.Proposal, a application, rel *releases) (*store.Outcome,
	error,
) {
	in, figure, reason, err := m.judge(ctx, p, a, rel.revisions)
	if err != nil {
		return nil, err
	}
	c := rel.carriage(a)
	after, err := m.after(ctx, a, c, in, figure)
	if err != nil {
		return nil, err
	}
	o := &store.Outcome{Verdict: store.OutcomeInconclusive, Insight: in.ID, Step: in.Scope, Figure: figure,
		Revision: m.active, MeasuredAt: m.now}
	var rolledBack store.OutcomeReason
	if !c.ended.IsZero() {
		o.Revision = c.last
	}
	switch {
	case after.expired || len(after.runs) >= m.runs && (figure == "" || after.items >= m.minItems):
	case !c.ended.IsZero():
		rolledBack = store.OutcomeRolledBack
	case m.now.Before(a.at.Add(measureWithin)):
		return nil, nil //nolint:nilnil // not due yet is neither an outcome nor an error
	}
	before, err := m.before(ctx, a, rel.revisions, after.runs, in, figure)
	if err != nil {
		return nil, err
	}
	o.Before.Runs, o.After.Runs = len(before.runs), len(after.runs)
	if before.expired || after.expired {
		o.Reason = cmp.Or(rolledBack, store.OutcomeHistoryExpired)
		return o, nil
	}
	if figure == figureWasteShare {
		if err := errors.Join(before.loadLineage(ctx, m.st), after.loadLineage(ctx, m.st)); err != nil {
			return nil, err
		}
	}
	if figure != "" {
		o.Before.Figure, o.Before.Items = before.figure(figure, in)
		if figure == figureDeadShare && zero(o.Before.Figure) { // a flaky cluster: every delivery recovered
			o.Figure, figure = figureRate, figureRate
			o.Before.Figure, o.Before.Items = before.figure(figure, in)
		}
		o.After.Figure, o.After.Items = after.figure(figure, in)
		o.Predicted = predicted(p.Report, figure, in.Scope, o.Before.Figure)
	}
	before.totals(&o.Before)
	after.totals(&o.After)
	if p.Kind == store.ProposalDistill && len(p.Steps) > 0 { // it changes one step (section 11.5)
		o.After.Coverage = after.coverage(p.Steps[0])
	}
	if o.Reason = cmp.Or(rolledBack, reason); o.Reason == "" {
		o.Verdict, o.Reason = verdictOf(o.Before, o.After, o.Predicted, m.minItems)
	}
	return o, nil
}

// counts reports whether a run can stand on either side: settled, and neither cancelled nor a replay, which picks
// its items.
func counts(r store.Run) bool {
	return !r.SettledAt.IsZero() && r.State != store.RunCancelled && r.Kind != store.RunKindReplay
}

// after reads the first runs that settled with the proposal in place and reached the judged step, in the order they
// settled, until they are m.runs and measure m.minItems items.
func (m measurer) after(ctx context.Context, a application, c carriage, in store.Insight, figure string) (*side,
	error,
) {
	reached := map[string]bool{}
	if figure != "" {
		ds, err := m.st.Deliveries(ctx, store.DeliveryFilter{Pipeline: m.pipeline, Step: in.Scope, Since: a.at})
		if err != nil {
			return nil, err
		}
		for _, dl := range ds {
			reached[dl.RunID] = true
		}
	}
	var runs []store.Run
	if err := m.eachRun(ctx, store.RunPosition{}, func(r store.Run) (bool, error) {
		if r.StartedAt.Before(a.at) {
			return false, nil
		}
		if counts(r) && c.carried(r) && (figure == "" || reached[r.ID]) {
			runs = append(runs, r)
		}
		return true, nil
	}); err != nil {
		return nil, err
	}
	slices.SortStableFunc(runs, func(x, y store.Run) int { return x.SettledAt.Compare(y.SettledAt) })
	s := m.newSide()
	for _, r := range runs {
		if s.expired || len(s.runs) >= m.runs && (figure == "" || s.items >= m.minItems) {
			break
		}
		if err := m.add(ctx, s, r, in, figure); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// before reads as many runs as after holds, of its kinds: the latest that started before the application, on the
// package the proposal was applied over, and reached the judged step. A run on any other package would credit the
// proposal with another change's effect.
func (m measurer) before(ctx context.Context, a application, revisions []store.Revision, after []store.Run,
	in store.Insight, figure string,
) (*side, error) {
	parents, since := map[store.RevisionID]bool{}, a.at
	for _, r := range revisions {
		if r.PackageHash == a.Parent {
			parents[r.ID] = true
			since = minTime(since, r.AppliedAt)
		}
	}
	s := m.newSide()
	err := m.eachRun(ctx, store.RunPosition{StartedAt: a.at, Seq: 1}, func(r store.Run) (bool, error) {
		if len(s.runs) >= len(after) || s.expired || r.StartedAt.Before(since) {
			return false, nil
		}
		if !counts(r) || !parents[r.Revision] ||
			!slices.ContainsFunc(after, func(x store.Run) bool { return x.Kind == r.Kind }) {
			return true, nil
		}
		if figure != "" {
			ds, err := m.st.Deliveries(ctx, store.DeliveryFilter{Pipeline: m.pipeline, Step: in.Scope, RunID: r.ID})
			if err != nil || len(ds) == 0 {
				return true, err
			}
		}
		return true, m.add(ctx, s, r, in, figure)
	})
	return s, err
}

// eachRun calls keep with the pipeline's runs after pos, newest first, until it returns false or fails.
func (m measurer) eachRun(ctx context.Context, pos store.RunPosition, keep func(store.Run) (bool, error)) error {
	for {
		runs, err := m.st.Runs(ctx, store.RunFilter{Pipeline: m.pipeline, After: pos, Limit: runPage})
		if err != nil {
			return err
		}
		for _, r := range runs {
			if more, err := keep(r); err != nil || !more {
				return err
			}
			pos = store.RunPosition{StartedAt: r.StartedAt, Seq: r.Seq}
		}
		if len(runs) < runPage {
			return nil
		}
	}
}

// side is the runs on one side of an application, and what the figures are computed from, the runs being the window.
type side struct {
	*Data
	runs []store.Run
	// items is how many items the judged figure is measured over.
	items int
	// expired says that retention deleted events of one of the runs, so the side is truncated.
	expired bool
}

func (m measurer) newSide() *side {
	return &side{Data: &Data{Pipeline: m.pipeline, Now: m.now, start: m.now}}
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

// add reads a run into a side. Retention deletes the oldest events first, so a run whose first event is held is
// whole; deliveries, audits and the items' lineage outlive their payloads, which no figure reads.
func (m measurer) add(ctx context.Context, s *side, r store.Run, in store.Insight, figure string) error {
	s.runs = append(s.runs, r)
	f := store.EventFilter{Pipeline: m.pipeline, RunID: r.ID, Kinds: []string{store.EventRunStarted}}
	started, err := m.st.PipelineEvents(ctx, f)
	if err != nil {
		return err
	}
	if len(started) == 0 {
		s.expired = true
		return nil
	}
	d := &Data{Pipeline: m.pipeline, Now: m.now, start: r.StartedAt}
	if d.Attempts, _, err = readAttempts(ctx, m.st, f); err != nil {
		return err
	}
	if d.Decisions, _, err = readReviews(ctx, m.st, f); err != nil {
		return err
	}
	d.Deliveries, err = m.st.Deliveries(ctx, store.DeliveryFilter{Pipeline: m.pipeline, RunID: r.ID})
	if err != nil {
		return err
	}
	if figure == figureDisagreement {
		audits, err := m.st.Audits(ctx, store.AuditFilter{Pipeline: m.pipeline, RunID: r.ID})
		if err != nil {
			return err
		}
		for _, x := range audits {
			if !x.FinishedAt.IsZero() {
				d.Audits = append(d.Audits, AuditOutcome{TS: x.FinishedAt, Step: x.Step, ItemID: x.ItemID,
					State: string(x.State), Agreement: x.Agreement})
			}
		}
	}
	_, n := d.figure(figure, in)
	s.items += n
	s.start = minTime(s.start, r.StartedAt)
	s.Attempts, s.Decisions = append(s.Attempts, d.Attempts...), append(s.Decisions, d.Decisions...)
	s.Deliveries, s.Audits = append(s.Deliveries, d.Deliveries...), append(s.Audits, d.Audits...)
	return nil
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
