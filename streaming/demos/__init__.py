"""Diagnostic Spark coursework demonstrations (P4.6).

These jobs are strictly diagnostic and isolated from the authoritative Lambda
speed/batch serving pipeline. They demonstrate Structured Streaming output
modes, event-time watermarking with late-data handling, arbitrary stateful
processing (``applyInPandasWithState``), vectorized ``pandas_udf`` vs native
expressions, grouped-aggregate ``pandas_udf`` (with ``groupBy`` and ``Window``),
and advanced SQL aggregations (``percentile_approx``, ``rollup``/``cube``, and
24-hour ``rangeBetween`` rolling statistics).

Run any demo via::

    python -m streaming.demos <name> --source ... --output-root ... [--available-now | --max-seconds N]
"""

from streaming.demos.common import DEMO_NAMES, DIAGNOSTIC_ISOLATION_NOTE

__all__ = ["DEMO_NAMES", "DIAGNOSTIC_ISOLATION_NOTE"]
