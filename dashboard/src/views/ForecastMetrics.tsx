import { useApi } from "../api";
import { Table } from "../Chart";
import { number } from "../format";
import type { ForecastModelMetrics, Reply } from "../types";
import { Card, Loaded, Notice } from "../ui";

export function ForecastMetrics({ modelId, refresh }: { modelId: string; refresh: number }) {
  const load = useApi<Reply<ForecastModelMetrics | null>>(
    `/api/v1/models/${encodeURIComponent(modelId)}/metrics`, refresh,
  );

  return (
    <Card title="Model performance" className="model-performance">
      <Loaded load={load} what="model metrics">
        {({ data, meta }) => {
          if (!data?.horizons.length) {
            return <Notice title="No test metrics available">{meta.reason ?? "This model has no per-horizon results."}</Notice>;
          }
          const rows = [...data.horizons].sort((a, b) => a.horizon_hours - b.horizon_hours);
          return (
            <>
              <p className="lead">
                Held-out test results across stations for <code>{data.model_id}</code>. MAE and RMSE are in µg/m³.
                Model scores use targets where both methods gave a prediction. Persistence scores use all targets it could predict.
              </p>
              <Table caption="Forecast errors by horizon"
                head={["Hours ahead", "Model samples", "Model MAE", "Model RMSE",
                  "Persistence samples", "Persistence MAE", "Persistence RMSE"]}
                rows={rows.map((row) => [row.horizon_hours, number(row.common_n), number(row.model_common_mae, 2),
                  number(row.model_common_rmse, 2), number(row.persistence_n), number(row.persistence_mae, 2),
                  number(row.persistence_rmse, 2)])} />
            </>
          );
        }}
      </Loaded>
    </Card>
  );
}
