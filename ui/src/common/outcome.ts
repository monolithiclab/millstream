import { useTranslation } from 'react-i18next';
import type { OutcomeFigure } from '../api/schema';
import { useFormat } from './useFormat';

// The figures an applied proposal is judged on (spec section 11.3), each in words and in its unit. The figure of an
// insight's evidence is any string: one this UI does not know keeps its name.
export function useOutcomeFigure() {
  const { t } = useTranslation();
  const f = useFormat();
  const figures: Record<OutcomeFigure, { label: string; format: (v: number) => string }> = {
    p95Seconds: { label: t('improve.outcome.figure.p95Seconds'), format: (v) => f.duration(v * 1000) },
    deadShare: { label: t('improve.outcome.figure.deadShare'), format: f.percent },
    rate: { label: t('improve.outcome.figure.rate'), format: f.percent },
    costPerOutput: { label: t('improve.outcome.figure.costPerOutput'), format: f.money },
    editRate: { label: t('improve.outcome.figure.editRate'), format: f.percent },
    rejectionRate: { label: t('improve.outcome.figure.rejectionRate'), format: f.percent },
    interventionRate: { label: t('improve.outcome.figure.interventionRate'), format: f.percent },
    wasteShare: { label: t('improve.outcome.figure.wasteShare'), format: f.percent },
    disagreementShare: { label: t('improve.outcome.figure.disagreementShare'), format: f.percent },
    costPerDelivery: { label: t('improve.outcome.figure.costPerDelivery'), format: f.money },
  };
  return (figure: string) =>
    figure in figures ? figures[figure as OutcomeFigure] : { label: figure, format: (v: number) => f.num(v) };
}
