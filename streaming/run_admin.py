"""Register an experiment run before (or without) running its speed job.

    python -m streaming.run_admin register-run --database urban_air_quality_quality \\
        --run-dir data/outputs/<paired-run> [--mode noisy] [--injector-version injector-v3-multisource] \\
        [--catalog-file catalog.json] [--mapping-file mappings.json]

Writes what ``api.repository`` reads for an experiment: one immutable
``experiment_runs`` document per run (run ID, comparison ID, mode, snapshot hash, rule
version, injector version, creation time) and the experiment station catalog
(``stations``/``station_weather``) from the frozen coverage catalog and station-weather
mappings. ``streaming.speed`` registers the same run from the first wrapper it sees,
so this command is optional; whoever registers first wins and nothing is updated.

Only ``run.json`` is read from the run directory, never the evaluator directory with
its labels. The injector version is therefore an argument, not read from the manifest.
"""

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from streaming.quality.contracts_v2 import MODE_TOPICS
from streaming.quality_paired import RUN_FILE


def read_run(run_dir: Path) -> dict[str, Any]:
    document = json.loads((Path(run_dir) / RUN_FILE).read_text(encoding="utf-8"))
    for field in ("comparison_id", "rule_version", "snapshot_id", "runs"):
        if field not in document:
            raise ValueError(f"{RUN_FILE} lacks {field}")
    return document


def register_run(
    database: Any, run: dict[str, Any], *, mode: str | None = None,
    injector_version: str | None = None, rule_version: str | None = None,
) -> list[dict[str, Any]]:
    """Register every mode of a paired run (or one) in an experiment database."""
    from database import speed

    modes = [mode] if mode else sorted(run["runs"])
    stored = []
    for name in modes:
        if name not in MODE_TOPICS or name not in run["runs"]:
            raise ValueError(f"the run has no mode {name!r}")
        stored.append(speed.register_experiment_run(
            database, run_id=run["runs"][name]["run_id"],
            rule_version=rule_version or run["rule_version"],
            comparison_id=run["comparison_id"], mode=name, snapshot_id=run["snapshot_id"],
            injector_version=injector_version, wrapper_version=2,
            topic=run["runs"][name]["topic"], source="register-run"))
    return stored


def register_catalog(database: Any, catalog_file: str | None, mapping_file: str | None) -> int:
    from database import speed
    from streaming.batch_input import BatchContext

    context = BatchContext.load(catalog_file=catalog_file, mapping_file=mapping_file)
    mapped: dict[str, str] = {}
    for row in sorted(context.mappings, key=lambda r: (r["station_id"], r["model"])):
        mapped.setdefault(row["station_id"], row["location_id"])
    stations = {str(s["station_id"]) for s in context.catalog or ()} | set(mapped)
    for station in sorted(stations):
        speed.register_station(database, station, mapped.get(station))
    return len(stations)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = result.add_subparsers(dest="command", required=True)
    command = commands.add_parser("register-run")
    command.add_argument("--database", default=os.getenv("QUALITY_MONGO_DATABASE"),
                         help="experiment database (default: QUALITY_MONGO_DATABASE)")
    command.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"))
    command.add_argument("--run-dir", type=Path, required=True,
                         help="paired run directory holding run.json")
    command.add_argument("--mode", choices=sorted(MODE_TOPICS), help="default: both modes")
    command.add_argument("--rule-version", help="default: the run's rule version")
    command.add_argument("--injector-version")
    command.add_argument("--catalog-file")
    command.add_argument("--mapping-file")
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    from database import MongoDB, speed
    from database import products as store

    run = read_run(args.run_dir)
    with MongoDB(args.mongo_uri, args.database) as repository:
        repository.initialize_quality()  # refuses a live database name
        store.initialize_products(repository.db, "experiment")
        speed.initialize_speed(repository.db, "experiment")
        stored = register_run(repository.db, run, mode=args.mode,
                              injector_version=args.injector_version,
                              rule_version=args.rule_version)
        stations = register_catalog(repository.db, args.catalog_file, args.mapping_file)
    print(json.dumps({"runs": [d["run_id"] for d in stored], "stations": stations}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
