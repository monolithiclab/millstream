package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/monolithiclab/millstream/internal/metrics"
	"github.com/monolithiclab/millstream/internal/store"
)

// rollupCursor is the projections row holding the last event the rollup read.
const rollupCursor = "rollup"

// rollupKey identifies one rollup row.
type rollupKey struct {
	pipeline, name, labels, minute string
}

// rollupAgg is a rollup row's increment.
type rollupAgg struct {
	count         int64
	sum, min, max float64
}

func (a *rollupAgg) add(v float64) {
	if a.count == 0 {
		a.min, a.max = v, v
	}
	a.count++
	a.sum += v
	a.min, a.max = min(a.min, v), max(a.max, v)
}

// Rollup is the rollup projector's unit: see store.Store.
func (s *Store) Rollup(ctx context.Context) (int, error) {
	var n int
	err := s.submit(ctx, unitRollup, func(w *wtx) error {
		var err error
		n, err = w.rollup()
		return err
	})
	return n, err
}

func (w *wtx) rollup() (int, error) {
	var cursor int64
	if err := w.queryRow(`SELECT seq FROM projections WHERE name = ?`, rollupCursor).Scan(&cursor); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("read rollup cursor: %w", err)
	}
	rows, err := w.query(`SELECT seq, ts, pipeline, run_id, kind, data FROM events WHERE seq > ? ORDER BY seq`+limitParam,
		cursor, store.RollupBatch)
	if err != nil {
		return 0, err
	}
	acc := map[rollupKey]*rollupAgg{}
	n := 0
	for rows.Next() {
		var ev store.Event
		var ts TimeCol
		var data string
		if err := rows.Scan(&ev.Seq, &ts, &ev.Pipeline, &ev.RunID, &ev.Kind, &data); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan event: %w", err)
		}
		ev.TS, ev.Data = ts.Time, json.RawMessage(data)
		for _, p := range metrics.Points(ev) {
			if err := addPoint(acc, ev.Pipeline, metrics.Minute(ev.TS), p); err != nil {
				_ = rows.Close()
				return 0, err
			}
		}
		cursor = ev.Seq
		n++
	}
	if err := closeRows(rows); err != nil {
		return 0, err
	}
	if err := w.sampleQueues(acc); err != nil {
		return 0, err
	}
	if err := w.writeRollups(acc); err != nil {
		return 0, err
	}
	_, err = w.exec(`INSERT INTO projections (name, seq) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET seq = excluded.seq`,
		rollupCursor, cursor)
	return n, err
}

// rollupRows is how many series one statement writes: every statement is a round trip on Postgres, made while the
// writer holds back every other unit.
const rollupRows = 100

// writeRollups adds the minutes of acc to the stored ones and to their series' running totals.
func (w *wtx) writeRollups(acc map[rollupKey]*rollupAgg) error {
	keys := slices.SortedFunc(maps.Keys(acc), compareRollupKeys)
	minutes, totals := make([][]any, 0, len(keys)), [][]any{}
	for i, k := range keys {
		a := acc[k]
		minutes = append(minutes, []any{k.pipeline, k.name, k.labels, k.minute, a.count, a.sum, a.min, a.max})
		count, sum := a.count, a.sum
		// A series' minutes follow each other, the latest last: one row per series, since a statement may not update a
		// row twice.
		if i > 0 && keys[i-1].pipeline == k.pipeline && keys[i-1].name == k.name && keys[i-1].labels == k.labels {
			before := totals[len(totals)-1]
			count, sum = count+before[3].(int64), sum+before[4].(float64)
			totals = totals[:len(totals)-1]
		}
		totals = append(totals, []any{k.pipeline, k.name, k.labels, count, sum, k.minute, a.count, a.sum})
	}
	if err := w.insertRows(`INSERT INTO metric_rollups (pipeline, name, labels_json, minute, count, sum, min, max)`,
		minutes, `ON CONFLICT (pipeline, name, labels_json, minute) DO UPDATE SET
			count = metric_rollups.count + excluded.count, sum = metric_rollups.sum + excluded.sum,
			min = CASE WHEN excluded.min < metric_rollups.min THEN excluded.min ELSE metric_rollups.min END,
			max = CASE WHEN excluded.max > metric_rollups.max THEN excluded.max ELSE metric_rollups.max END`); err != nil {
		return fmt.Errorf("roll up metrics: %w", err)
	}
	// The running totals: a later minute replaces the latest one, the same minute adds to it.
	if err := w.insertRows(`INSERT INTO metric_totals (pipeline, name, labels_json, count, sum, last_minute, last_count,
		last_sum)`, totals, `ON CONFLICT (pipeline, name, labels_json) DO UPDATE SET
			count = metric_totals.count + excluded.count, sum = metric_totals.sum + excluded.sum,
			last_minute = CASE WHEN excluded.last_minute > metric_totals.last_minute THEN excluded.last_minute
				ELSE metric_totals.last_minute END,
			last_count = CASE WHEN excluded.last_minute > metric_totals.last_minute THEN excluded.last_count
				WHEN excluded.last_minute = metric_totals.last_minute THEN metric_totals.last_count + excluded.last_count
				ELSE metric_totals.last_count END,
			last_sum = CASE WHEN excluded.last_minute > metric_totals.last_minute THEN excluded.last_sum
				WHEN excluded.last_minute = metric_totals.last_minute THEN metric_totals.last_sum + excluded.last_sum
				ELSE metric_totals.last_sum END`); err != nil {
		return fmt.Errorf("total metrics: %w", err)
	}
	return nil
}

// insertRows inserts rows, all as long as each other, rollupRows a statement: insert, their VALUES, then onConflict.
func (w *wtx) insertRows(insert string, rows [][]any, onConflict string) error {
	for chunk := range slices.Chunk(rows, rollupRows) {
		row := ", (?" + strings.Repeat(", ?", len(chunk[0])-1) + ")"
		// Not through exec: a statement per number of rows would fill the writer's prepared ones.
		query := w.s.rebind(insert + " VALUES " + strings.Repeat(row, len(chunk))[2:] + " " + onConflict)
		if _, err := w.tx.ExecContext(w.ctx, query, slices.Concat(chunk...)...); err != nil {
			return err
		}
	}
	return nil
}

func compareRollupKeys(a, b rollupKey) int {
	return cmp.Or(strings.Compare(a.pipeline, b.pipeline), strings.Compare(a.name, b.name),
		strings.Compare(a.labels, b.labels), strings.Compare(a.minute, b.minute))
}

func addPoint(acc map[rollupKey]*rollupAgg, pipelineName string, minute time.Time, p metrics.Point) error {
	labels := p.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	body, err := json.Marshal(labels) // map keys marshal sorted: one encoding per label set
	if err != nil {
		return fmt.Errorf("encode labels of %s: %w", p.Name, err)
	}
	k := rollupKey{pipeline: pipelineName, name: p.Name, labels: string(body), minute: formatTime(minute)}
	a := acc[k]
	if a == nil {
		a = &rollupAgg{}
		acc[k] = a
	}
	a.add(p.Value)
	return nil
}

// sampleQueues adds a sample of the queue depth and the oldest pending age of every step of the active pipelines'
// active revisions, and of every other step with due deliveries, at the batch instant: zero for a step whose queue
// is empty, so a drained queue shows as drained.
func (w *wtx) sampleQueues(acc map[rollupKey]*rollupAgg) error {
	type queue struct {
		depth  int64
		oldest TimeCol
	}
	queues := map[store.StepRef]queue{}
	rows, err := w.query(`SELECT id, active_revision FROM pipelines WHERE state = 'active'`)
	if err != nil {
		return err
	}
	active := map[string]store.RevisionID{}
	for rows.Next() {
		var name string
		var rev store.RevisionID
		if err := rows.Scan(&name, &rev); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan pipeline: %w", err)
		}
		active[name] = rev
	}
	if err := closeRows(rows); err != nil {
		return err
	}
	for name, id := range active {
		rev, err := w.revision(id)
		if err != nil {
			return err
		}
		for step := range rev.p.Steps {
			queues[store.StepRef{Pipeline: name, Step: step}] = queue{}
		}
	}
	rows, err = w.query(`SELECT pipeline, step, COUNT(*), MIN(next_attempt_at) FROM deliveries
		WHERE state = ? AND next_attempt_at <= ? GROUP BY pipeline, step`, store.DeliveryPending, w.ts())
	if err != nil {
		return err
	}
	for rows.Next() {
		var ref store.StepRef
		var q queue
		if err := rows.Scan(&ref.Pipeline, &ref.Step, &q.depth, &q.oldest); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan queue: %w", err)
		}
		queues[ref] = q
	}
	if err := closeRows(rows); err != nil {
		return err
	}
	minute := metrics.Minute(w.now)
	for ref, q := range queues {
		age := 0.0
		if q.depth > 0 {
			age = float64(millis(w.now.Sub(q.oldest.Time))) / 1000
		}
		labels := map[string]string{"step": ref.Step}
		if err := addPoint(acc, ref.Pipeline, minute, metrics.Point{Name: metrics.QueueDepth, Labels: labels,
			Value: float64(q.depth)}); err != nil {
			return err
		}
		if err := addPoint(acc, ref.Pipeline, minute, metrics.Point{Name: metrics.OldestPending, Labels: labels,
			Value: age}); err != nil {
			return err
		}
	}
	return nil
}

// MetricRollups returns the rollups f selects, by pipeline, name, labels and minute.
func (s *Store) MetricRollups(ctx context.Context, f store.MetricFilter) ([]store.MetricRollup, error) {
	var w where
	w.eq("pipeline", f.Pipeline)
	w.eq("name", f.Name)
	w.since("minute", f.Since)
	out, err := scan(ctx, s.read, `SELECT pipeline, name, labels_json, minute, count, sum, min, max FROM metric_rollups`+
		w.String()+` ORDER BY pipeline, name, labels_json, minute`, w.args,
		func(rows *sql.Rows) (store.MetricRollup, error) {
			var r store.MetricRollup
			var labels string
			var minute TimeCol
			if err := rows.Scan(&r.Pipeline, &r.Name, &labels, &minute, &r.Count, &r.Sum, &r.Min, &r.Max); err != nil {
				return r, fmt.Errorf("scan rollup: %w", err)
			}
			var err error
			if r.Labels, err = decodeLabels(r.Name, labels); err != nil {
				return r, err
			}
			r.Minute = minute.Time
			return r, nil
		})
	if err != nil {
		return nil, fmt.Errorf("metric rollups: %w", err)
	}
	return out, nil
}

// MetricTotals returns every series' running totals, which the rollup keeps beside its minutes and retention
// leaves: their sums over every minute rolled up, and their latest minute's.
func (s *Store) MetricTotals(ctx context.Context) ([]store.MetricTotal, error) {
	out, err := scan(ctx, s.read, `SELECT pipeline, name, labels_json, count, sum, last_minute, last_count, last_sum
		FROM metric_totals ORDER BY pipeline, name, labels_json`, nil,
		func(rows *sql.Rows) (store.MetricTotal, error) {
			var m store.MetricTotal
			var labels string
			var last TimeCol
			if err := rows.Scan(&m.Pipeline, &m.Name, &labels, &m.Count, &m.Sum, &last, &m.LastCount,
				&m.LastSum); err != nil {
				return m, fmt.Errorf("scan metric total: %w", err)
			}
			var err error
			if m.Labels, err = decodeLabels(m.Name, labels); err != nil {
				return m, err
			}
			m.Last = last.Time
			return m, nil
		})
	if err != nil {
		return nil, fmt.Errorf("metric totals: %w", err)
	}
	return out, nil
}

// decodeLabels decodes a rollup's labels_json: nil when it has none.
func decodeLabels(name, raw string) (map[string]string, error) {
	var labels map[string]string
	if err := json.Unmarshal([]byte(raw), &labels); err != nil {
		return nil, fmt.Errorf("rollup %s labels: %w", name, err)
	}
	if len(labels) == 0 {
		return nil, nil
	}
	return labels, nil
}
