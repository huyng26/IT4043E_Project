"""CLI entry point for P4.6 diagnostic Spark coursework demonstrations.

Usage::

    python -m streaming.demos <demo> --source <src> --output-root <root> [--available-now | --max-seconds N]

Supported demos: ``output-modes``, ``watermark``, ``stateful``, ``udfs``,
``custom-agg``, ``advanced-agg``.
"""

import argparse
import json
import os
from typing import Any

from streaming.demos.common import DEMO_NAMES, json_default, spark_session
from streaming.demos.output_modes import OUTPUT_MODES
from streaming.demos.stateful import DEFAULT_FLATLINE_TOLERANCE, DEFAULT_SPIKE_DELTA
from streaming.products import RULE_VERSIONS


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        prog="python -m streaming.demos",
        description="Run isolated P4.6 diagnostic Spark demonstrations and save evidence.",
    )
    result.add_argument("demo", choices=DEMO_NAMES, help="demonstration group to run")
    result.add_argument(
        "--source",
        required=True,
        help=(
            "Kafka topic(s) (e.g. air_quality_raw,weather_raw), local/HDFS path, "
            "prefixed source (kafka:, json:, parquet:), or synthetic:<N> for batch demos"
        ),
    )
    result.add_argument(
        "--output-root",
        required=True,
        help="local path or hdfs:// URI (writes under <output-root>/<demo>/<run-ts>/)",
    )
    result.add_argument("--run-id", help="optional run timestamp/label (default: UTC timestamp)")
    result.add_argument(
        "--source-format",
        default="auto",
        choices=("auto", "kafka", "json", "parquet", "synthetic"),
        help="override automatic source format detection",
    )
    result.add_argument("--dataset", default="live", choices=("live", "experiment"))
    result.add_argument(
        "--experiment-run-id",
        default="live",
        help="wrapper run_id when reading experiment Kafka topics",
    )
    result.add_argument("--rule-version", default="rules-v2", choices=RULE_VERSIONS)
    result.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
    )
    result.add_argument("--starting-offsets", default="earliest")
    result.add_argument(
        "--checkpoint-root",
        help="base checkpoint directory (default: sibling checkpoints/diagnostics)",
    )
    result.add_argument(
        "--checkpoint-dir",
        help="explicit checkpoint directory (useful to restart the stateful demo)",
    )
    trigger_group = result.add_mutually_exclusive_group()
    trigger_group.add_argument(
        "--available-now",
        action="store_true",
        help="drain available input with trigger(availableNow=True) and exit",
    )
    trigger_group.add_argument(
        "--max-seconds",
        type=int,
        help="bound streaming execution to N seconds (0 uses availableNow=True); ignored by batch demos",
    )
    result.add_argument("--trigger-seconds", type=int, default=5)
    result.add_argument("--max-files-per-trigger", type=int)
    result.add_argument(
        "--master",
        default=os.getenv("SPARK_MASTER"),
        help="default: SPARK_MASTER, else spark-defaults.conf",
    )
    result.add_argument("--shuffle-partitions", type=int)

    # Demo-specific options
    result.add_argument(
        "--mode",
        default="all",
        choices=("all", *OUTPUT_MODES),
        help="output-modes demo: which output mode(s) to run",
    )
    result.add_argument(
        "--watermark-delay",
        default="24 hours",
        help="watermark / stateful event-time delay (default: '24 hours')",
    )
    result.add_argument(
        "--window-duration",
        default="1 hour",
        help="watermark demo tumbling window width (default: '1 hour')",
    )
    result.add_argument(
        "--timeout-mode",
        default="processing",
        choices=("processing", "event"),
        help="stateful demo GroupState timeout mode",
    )
    result.add_argument(
        "--timeout-seconds",
        type=int,
        default=3600,
        help="stateful demo timeout duration in seconds",
    )
    result.add_argument(
        "--flatline-tolerance",
        type=float,
        default=DEFAULT_FLATLINE_TOLERANCE,
        help="stateful demo absolute tolerance for consecutive flatline counts",
    )
    result.add_argument(
        "--spike-delta",
        type=float,
        default=DEFAULT_SPIKE_DELTA,
        help="stateful demo |value - ewma| spike threshold (ug/m3)",
    )
    result.add_argument(
        "--repeats",
        type=int,
        default=3,
        help="udfs demo: timed repeats per implementation after warmup",
    )
    result.add_argument(
        "--percentile-accuracy",
        type=int,
        default=10000,
        help="advanced-agg demo: accuracy parameter for percentile_approx",
    )
    return result


def dispatch(spark: Any, args: argparse.Namespace) -> dict[str, Any]:
    """Dispatch parsed CLI arguments to the selected demo module."""
    use_available_now = bool(
        args.available_now or args.max_seconds is None or args.max_seconds <= 0
    )
    max_seconds = None if use_available_now else int(args.max_seconds)

    if args.demo == "output-modes":
        from streaming.demos.output_modes import run_output_modes_demo

        return run_output_modes_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            mode=args.mode,
            source_format=args.source_format,
            bootstrap_servers=args.bootstrap_servers,
            starting_offsets=args.starting_offsets,
            dataset=args.dataset,
            experiment_run_id=args.experiment_run_id,
            rule_version=args.rule_version,
            checkpoint_root=args.checkpoint_root,
            available_now=use_available_now,
            max_seconds=max_seconds,
            trigger_seconds=args.trigger_seconds,
            max_files_per_trigger=args.max_files_per_trigger,
        )

    if args.demo == "watermark":
        from streaming.demos.watermark import run_watermark_demo

        return run_watermark_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            watermark_delay=args.watermark_delay,
            window_duration=args.window_duration,
            source_format=args.source_format,
            bootstrap_servers=args.bootstrap_servers,
            starting_offsets=args.starting_offsets,
            dataset=args.dataset,
            experiment_run_id=args.experiment_run_id,
            rule_version=args.rule_version,
            checkpoint_root=args.checkpoint_root,
            available_now=use_available_now,
            max_seconds=max_seconds,
            trigger_seconds=args.trigger_seconds,
            max_files_per_trigger=args.max_files_per_trigger,
        )

    if args.demo == "stateful":
        from streaming.demos.stateful import run_stateful_demo

        return run_stateful_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            checkpoint_dir=args.checkpoint_dir,
            checkpoint_root=args.checkpoint_root,
            timeout_mode=args.timeout_mode,
            timeout_seconds=args.timeout_seconds,
            watermark_delay=args.watermark_delay,
            flatline_tolerance=args.flatline_tolerance,
            spike_delta=args.spike_delta,
            source_format=args.source_format,
            bootstrap_servers=args.bootstrap_servers,
            starting_offsets=args.starting_offsets,
            dataset=args.dataset,
            experiment_run_id=args.experiment_run_id,
            rule_version=args.rule_version,
            available_now=use_available_now,
            max_seconds=max_seconds,
            trigger_seconds=args.trigger_seconds,
            max_files_per_trigger=args.max_files_per_trigger,
        )

    if args.demo == "udfs":
        from streaming.demos.udfs import run_udfs_demo

        return run_udfs_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            source_format=args.source_format,
            repeats=args.repeats,
        )

    if args.demo == "custom-agg":
        from streaming.demos.custom_agg import run_custom_agg_demo

        return run_custom_agg_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            source_format=args.source_format,
        )

    if args.demo == "advanced-agg":
        from streaming.demos.advanced_agg import run_advanced_agg_demo

        return run_advanced_agg_demo(
            spark,
            source=args.source,
            output_root=args.output_root,
            run_id=args.run_id,
            source_format=args.source_format,
            percentile_accuracy=args.percentile_accuracy,
        )

    raise ValueError(f"unknown demo: {args.demo}")


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.max_seconds is not None and args.max_seconds < 0:
        raise ValueError("--max-seconds must be >= 0")
    if args.trigger_seconds < 1:
        raise ValueError("--trigger-seconds must be >= 1")
    if args.repeats < 1:
        raise ValueError("--repeats must be >= 1")

    spark = spark_session(
        f"spark-demo-{args.demo}",
        master=args.master,
        shuffle_partitions=args.shuffle_partitions,
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        outcome = dispatch(spark, args)
    finally:
        spark.stop()
    summary = {
        "demo": outcome["demo"],
        "run_dir": outcome["run_dir"],
        "files": outcome["files"],
        "timings": outcome["timings"],
    }
    print(json.dumps(summary, indent=2, sort_keys=True, default=json_default))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
