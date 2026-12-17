import { useTranslation } from 'react-i18next';
import type { OutcomeSide, ProposalOutcome } from '../../api/schema';
import { useOutcomeFigure } from '../../common/outcome';
import { ScrollRegion } from '../../common/ScrollRegion';
import { StatusText, type StatusKey } from '../../common/Status';
import { useFormat } from '../../common/useFormat';
import { table, td, th } from './table';

const glyphs: Record<ProposalOutcome['verdict'], StatusKey> = {
  met: 'passed',
  missed: 'failed',
  inconclusive: 'muted',
};

// What an applied proposal did (spec 11.3): the verdict, and the runs before and after beside what was predicted.
export function Outcome({ outcome: o }: { outcome: ProposalOutcome }) {
  const { t } = useTranslation();
  const f = useFormat();
  const figureOf = useOutcomeFigure();
  const verdicts = {
    met: t('improve.outcome.met'),
    missed: t('improve.outcome.missed'),
    inconclusive: t('improve.outcome.inconclusive'),
  };
  const reasons = {
    rolledBack: t('improve.outcome.reason.rolledBack'),
    historyExpired: t('improve.outcome.reason.historyExpired'),
    noInsight: t('improve.outcome.reason.noInsight'),
    noFigure: t('improve.outcome.reason.noFigure'),
    tooFewItems: t('improve.outcome.reason.tooFewItems'),
    nothingToImprove: t('improve.outcome.reason.nothingToImprove'),
  };
  const figure = o.figure === undefined ? null : figureOf(o.figure);
  const row = (label: string, value: (s: OutcomeSide) => number | null, format: (v: number) => string) => ({
    label,
    before: value(o.before),
    after: value(o.after),
    format,
  });
  const rows = [
    ...(figure === null ? [] : [row(figure.label, (s) => s.figure, figure.format)]),
    row(t('improve.outcome.perApproved'), (s) => s.costPerApprovedItem, f.money),
    row(t('improve.outcome.intervention'), (s) => s.interventionRate, f.percent),
    ...(o.after.coverage === null ? [] : [row(t('improve.outcome.coverage'), (s) => s.coverage, f.percent)]),
    row(t('improve.outcome.runs'), (s) => s.runs, f.num),
    ...(figure === null ? [] : [row(t('improve.outcome.items'), (s) => s.items, f.num)]),
  ];
  const cell = (v: number | null, format: (v: number) => string) => (v === null ? '—' : format(v));
  return (
    <div className="flex flex-col gap-3">
      <p className="m-0 flex flex-wrap items-center gap-x-3 gap-y-1 text-ui">
        <StatusText status={glyphs[o.verdict]} label={verdicts[o.verdict]} />
        {o.reason !== undefined && <span className="text-small text-ink-2">{reasons[o.reason]}</span>}
      </p>
      {figure !== null && o.predicted !== null && (
        <p className="m-0 text-small">
          {t('improve.outcome.predicted', { figure: figure.label, value: figure.format(o.predicted) })}
        </p>
      )}
      <ScrollRegion label={t('improve.outcome.tableLabel')} className="overflow-x-auto">
        <table className={table}>
          <caption className="pb-1.5 text-left text-small text-ink-2">
            {o.step === undefined
              ? t('improve.outcome.measured', { when: f.dateTime(o.measuredAt) })
              : t('improve.outcome.measuredAt', { step: o.step, when: f.dateTime(o.measuredAt) })}
          </caption>
          <thead>
            <tr>
              <th scope="col" className={th}>
                {t('improve.backtest.measure')}
              </th>
              <th scope="col" className={th}>
                {t('improve.before')}
              </th>
              <th scope="col" className={th}>
                {t('improve.after')}
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.label}>
                <th scope="row" className={`${td} text-left font-normal`}>
                  {r.label}
                </th>
                <td className={td}>{cell(r.before, r.format)}</td>
                <td className={td}>{cell(r.after, r.format)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </ScrollRegion>
    </div>
  );
}
