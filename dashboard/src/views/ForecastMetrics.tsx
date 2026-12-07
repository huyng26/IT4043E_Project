import { useApi } from "../api";
import { Table } from "../Chart";
import { number } from "../format";
import type { ForecastHorizonMetrics, ForecastModelMetrics, Reply } from "../types";
import { Card, Loaded, Notice } from "../ui";

function comparable(row: ForecastHorizonMetrics) {
  return row.common_n > 0
    && row.common_n === row.persistence_n
    && row.model_common_mae != null
    && row.persistence_mae != null;
}

function Mae({ value, max, baseline = false }: { value: number | null; max: number; baseline?: boolean }) {
  return (
    <span className="mae-cell">
      {number(value, 2)}
      {value != null && max > 0 && (
        <span className="mae-track" aria-hidden="true">
          <span
            className={baseline ? "mae-baseline" : "mae-model"}
            style={{ width: `${100 * value / max}%` }}
          />
        </span>
      )}
    </span>
  );
}

export function ForecastMetrics({ modelId, refresh }: { modelId: string; refresh: number }) {
  const load = useApi<Reply<ForecastModelMetrics | null>>(
    `/api/v1/models/${encodeURIComponent(modelId)}/metrics`, refresh,
  );

  return (
    <Card title="Model performance" className="model-performance">
      <Loaded load={load} what="model metrics">
        {({ data, meta }) => {
          if (!data?.horizons.length) {
            return (
              <Notice title="No test metrics available">
                {meta.reason ?? "This model has no per-horizon results."}
              </Notice>
            );
          }
          const rows = [...data.horizons].sort((a, b) => a.horizon_hours - b.horizon_hours);
          const maxMae = Math.max(
            0,
            ...rows
              .filter(comparable)
              .flatMap((row) => [row.model_common_mae ?? 0, row.persistence_mae ?? 0]),
          );
          const tableRows = rows.map((row) => {
            const scale = comparable(row) ? maxMae : 0;
            return [
              row.horizon_hours,
              number(row.common_n),
              <Mae value={row.model_common_mae} max={scale} />,
              number(row.model_common_rmse, 2),
              number(row.persistence_n),
              <Mae value={row.persistence_mae} max={scale} baseline />,
              number(row.persistence_rmse, 2),
            ];
          });

          return (
            <>
              <p className="lead">
                Held-out test results across stations for <code>{data.model_id}</code>. Lower MAE and RMSE are better (µg/m³).
                Model scores use targets where both methods gave a prediction. Persistence scores use all targets it could predict.
              </p>
              {maxMae > 0 && <p className="muted">MAE bars compare scores on the same test targets.</p>}
              <Table
                caption="Forecast errors by horizon"
                head={[
                  "Hours ahead",
                  "Model samples",
                  "Model MAE",
                  "Model RMSE",
                  "Persistence samples",
                  "Persistence MAE",
                  "Persistence RMSE",
                ]}
                rows={tableRows}
              />
            </>
          );
        }}
      </Loaded>
    </Card>
  );
}
