# IT4043E scope review

Reviewed commit `48e7575` on 2026-12-21 against the
[milestone guidelines](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing#guidelines-for-milestone-project).

**Keep the Lambda design. Reduce the number of workflows the team maintains and demonstrates.**
The [current state](current-state.md) and [report draft](report-draft.md) still
leave real source coverage, recovery and cluster results open. One measured run
would answer more of the remaining course questions than another feature.

## What to simplify first

| Priority | Finding | Recommendation |
| --- | --- | --- |
| High | The [Compose pipeline](../compose.yaml#L94) inherits [`streaming.spark`](../Dockerfile.spark#L42). It can succeed without producing the hourly values the dashboard needs. [K3s](../deploy/k3s/spark-speed.yaml#L31) runs `streaming.speed`. | Use K3s for the assessed walkthrough. Keep Compose for source checks and the older job for rollback. If local product testing becomes necessary, run the existing speed job with its own checkpoint. Never run both writers against the same serving database. |
| High | The [original quality job](../streaming/quality_spark.py#L100) handles wrapper v1. [Speed in experiment mode](streaming.md#one-engine-two-scopes) already handles v1 and v2. Maintaining two paths for new experiments multiplies the cases to explain and test. | Freeze the old job and PM2.5-only injector for reproducibility. Use one paired snapshot, one injector version and one rules version for new results. Retain old fixtures and receipt tests until historical runs can be reproduced. |
| Medium | [`decide_record`](../streaming/products.py#L122) parses and validates the experiment wrapper. [`Ingestor.process`](../streaming/speed_core.py#L274) calls [`_wrapper`](../streaming/speed_core.py#L128) to do it again for the same decision. | Decode once and pass validated metadata to the receipt writer. Keep the batch output schema unchanged. Check malformed wrappers, other run IDs, conflicting deliveries and both wrapper versions. This removes duplicate logic. No timing gain has been measured. |
| Medium | [Spark diagnostics, benchmarks and the station graph](course-requirements.md#spark-skills) compete for demo time with the actual pipeline. | Keep them as bounded evidence jobs. Show one meaningful graph result, such as isolated station groups, and save the remaining plans and outputs for the report. Defer the 5M stretch benchmark until the smaller runs expose a question it can answer. |

## Complexity that earns its place

The course permits Lambda or Kappa and asks for distributed storage, messaging,
NoSQL, Spark and Kubernetes or cloud deployment. The chosen stack covers those
roles. The guidelines also list GraphFrames, MLlib and streaming state, and ask
for lessons on monitoring, recovery and scaling. Keep evidence for those topics.
The [coverage matrix](course-requirements.md) tracks implementation separately
from execution.

- **Corrections and recovery.** A later null revision can remove a usable
  reading. Serving an older batch value until the next rebuild would resurrect
  it. Keep [per-key selection and race checks](../database/serving.py#L497),
  dirty retries and the [archive cutoff](../streaming/archive.py#L258). Test a
  restart and compare resulting values and counts before claiming exactly-once
  results. The external MongoDB writes can be retried.
- **Two validation outcomes.** The [strict source projection](../streaming/processing.py#L192)
  records malformed input. [Speed](../streaming/speed_core.py#L258) and
  [batch](../streaming/spark_products.py#L146) share product rules that can repair
  some inputs. Preserve that distinction even when removing duplicate wrapper parsing.
- **Warnings.** A correction can affect later hours because warnings use
  recent history. [Recomputation](../streaming/speed_core.py#L436) reads stored
  decisions per key. Measure affected keys, MongoDB reads and batch duration
  during a correction burst before introducing a cache or rewriting this path.

## Next evidence to collect

1. Freeze a real bounded PM2.5 and weather snapshot. Report station coverage,
   gaps and whether enough history exists for a held-out forecast comparison.
   The [20–50 stations over 30 days](architecture.md#scope-and-sample) are a target.
2. On K3s, trace one station-hour from Kafka to the dashboard. Replay a duplicate,
   apply a null correction, restart the speed job and rebuild from a cutoff that
   includes the correction. Save the offsets, product versions, counts and API
   output. Verify the old value stays retracted and speed and batch agree.
3. Run the paired experiment on isolated topics. Compare matched station-hours
   and forecast error against persistence where coverage permits. Attach Spark
   plans, resource metrics and recovery observations to the [report](report-draft.md).
   Label synthetic scale results separately from real station coverage.

## Review limits

CodeGraph tracing and local tests covered products, speed logic, serving,
quality transport, paired experiments and archive behavior. Of 225 tests,
221 passed. One real MongoDB concurrency test and three opt-in Spark archive
tests were skipped. This review did not exercise live sources or a cluster.
