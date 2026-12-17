"""One Markdown report from the ``metrics.json`` files of a results directory.

    python -m bench.report --output OUT [--markdown OUT/summary.md]

Standard library only, so it also runs on a laptop after ``kubectl cp`` / ``hdfs dfs -get``
of the results. Cold = first run of a query shape in the Spark application (not a cold
disk); warm = median of the later runs. Scan figures come from the executed scan's SQL
metrics, shuffle and spill from the stage metrics of the last run.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

MIB = 1024 * 1024


def _s(value):
    return "n/a" if value is None else f"{value:.2f}"


def _mib(value):
    return "n/a" if value is None else f"{value / MIB:.2f}"


def _n(value):
    return "n/a" if value is None else f"{value:,}"


def plan_summary(facts):
    """The executed plan in a few words (what Spark did, not what was requested)."""
    parts = list(facts.get("join_strategies") or [])
    if facts.get("exchanges"):
        parts.append(f"{facts['exchanges']} Exchange")
    elif facts.get("join_strategies"):
        parts.append("no Exchange")
    if any("date" in f for f in facts.get("partition_filters") or []):
        parts.append("PartitionFilters(date)")
    if facts.get("dynamic_pruning"):
        parts.append("dynamic pruning")
    if facts.get("bucketed_scan"):
        parts.append("bucketed scan")
    if facts.get("coalesced_shuffle_read"):
        parts.append("coalesced shuffle read")
    if facts.get("skew_join"):
        parts.append("skew join")
    if facts.get("in_memory_scan"):
        parts.append("InMemoryTableScan")
    pushed = [f for f in facts.get("pushed_filters") or [] if "EqualTo" in f or "GreaterThan" in f]
    if pushed:
        parts.append("pushed filters")
    return "; ".join(parts) or "-"


def case_row(case):
    scan, stages = case.get("scan") or {}, case.get("stages_last_run") or case.get("stages_all_rounds") or {}
    spill = None
    if stages.get("available"):
        spill = (stages.get("memoryBytesSpilled", 0) or 0) + (stages.get("diskBytesSpilled", 0) or 0)
    cells = [
        f"`{case['case']}`", _s(case.get("seconds_cold")), _s(case.get("seconds_warm_median")),
        _n(scan.get("files_read")), _mib(scan.get("bytes_read")),
        _mib(stages.get("inputBytes")) if stages.get("available") else "n/a",
        _mib(stages.get("shuffleReadBytes")) if stages.get("available") else "n/a",
        _mib(stages.get("shuffleWriteBytes")) if stages.get("available") else "n/a",
        _mib(spill), _n(stages.get("numTasks")) if stages.get("available") else "n/a",
        plan_summary(case.get("plan_facts") or {}),
    ]
    return "| " + " | ".join(cells) + " |"


HEADER = (
    "| Case | Cold s | Warm median s | Files read | Scan MiB | Input MiB | Shuffle read MiB | "
    "Shuffle write MiB | Spill MiB | Tasks | Executed plan |\n"
    "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |"
)


def render(results):
    if not results:
        return "No metrics.json files found.\n"
    first = results[0]
    env = first.get("environment", {})
    executors = [e for e in env.get("executors", []) if str(e.get("id")) != "driver"]
    lines = [
        f"# Benchmark report: workload `{first['workload']}` ({first['records']:,} synthetic records)",
        "",
        f"- dataset: `{first['dataset']}` (synthetic; never real air quality data)",
        f"- workload hash: `{first['workload_hash'][:16]}`; commit `{str(env.get('commit', '?'))[:12]}` "
        f"(dirty tree: {env.get('dirty_tree', '?')}); Spark {env.get('spark_version', '?')}, "
        f"Java {env.get('java', '?')}, master `{env.get('master', '?')}`",
        f"- executors: {len(executors)} ("
        + ", ".join(f"{e.get('id')}@{e.get('host')} {e.get('cores')} cores" for e in executors) + ")"
        if executors else "- executors: driver only (local mode) or REST unavailable",
        f"- runs per case: {first.get('reps')} (first is cold)",
        "",
    ]
    for result in results:
        lines += [f"## {result['experiment']}", "", HEADER]
        lines += [case_row(c) for c in result["cases"]]
        lines += ["", "Assertions about the executed plans and results:", ""]
        for name, item in sorted(result["assertions"].items()):
            detail = f" ({item['detail']})" if item.get("detail") else ""
            lines.append(f"- {'PASS' if item['ok'] else '**FAIL**'} `{name}`{detail}")
        if result.get("findings"):
            lines += ["", "Findings:", ""] + [f"- {f}" for f in result["findings"]]
        lines.append("")
    lines += [
        "Caveats: cold is the first run in this Spark application and does not flush the OS page "
        "cache; timings come from one cluster at one time and are not a scale extrapolation; a "
        "slower optimisation is a valid result.",
        "",
    ]
    return "\n".join(lines)


def load(output):
    found = sorted(Path(output).glob("*/metrics.json"))
    return [json.loads(p.read_text(encoding="utf-8")) for p in found]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--output", required=True, help="local results directory")
    parser.add_argument("--markdown", help="write the report here as well as stdout")
    args = parser.parse_args(argv)
    results = load(args.output)
    text = render(results)
    if args.markdown:
        target = Path(args.markdown)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    sys.stdout.write(text)
    return 0 if results else 1


if __name__ == "__main__":
    raise SystemExit(main())
