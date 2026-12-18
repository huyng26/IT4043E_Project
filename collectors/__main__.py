"""Global discovery, durable near-realtime crawling, and bounded reads."""

import argparse
import json
import logging
import os
import signal
import threading
from contextlib import closing
from datetime import datetime, timedelta

from collectors.bounded import collect_bounded
from collectors.bounded_profile import load_bounded_profile
from collectors.http import HTTPClient
from collectors.openaq import OpenAQ
from collectors.scheduler import Crawler, Lease
from collectors.service import recover_pending
from collectors.settings import load_settings
from collectors.storage import Store, now
from database import MongoDB
from database.migrations import migrate_envelopes
from models import digest, timestamp, utc_time
from streaming.kafka import KafkaManager

LOGGER = logging.getLogger("collectors")


def parser():
    result = argparse.ArgumentParser(
        description="Collect OpenAQ and Open-Meteo data globally or from a bounded profile"
    )
    result.add_argument("--config")
    commands = result.add_subparsers(dest="command", required=True)
    commands.add_parser("init-db")
    commands.add_parser("status")
    commands.add_parser("recover")
    commands.add_parser(
        "migrate",
        help="Requeue legacy serving-database input through Kafka and Spark",
    )
    discovery = commands.add_parser(
        "discover", help="Resume the complete global catalog"
    )
    discovery.add_argument(
        "--max-pages", type=int, default=0, help="0 means finish the catalog"
    )
    discovery.add_argument("--refresh", action="store_true")
    for name in ("run", "poll"):
        command = commands.add_parser(name)
        command.add_argument(
            "--source", choices=("all", "openaq", "weather"), default="all"
        )
        if name == "run":
            command.add_argument("--publish", action="store_true")
        else:
            command.add_argument("--max-jobs", type=int, default=10)
    backfill = commands.add_parser(
        "backfill", help="Queue bounded history for every catalog sensor"
    )
    backfill.add_argument("--start")
    backfill.add_argument("--end")
    bounded = commands.add_parser("collect-bounded", help="Stage a finite PM2.5 and weather selection")
    bounded.add_argument("--profile", required=True)
    publish = commands.add_parser("publish")
    publish.add_argument("--limit", type=int, default=1000)
    cities = commands.add_parser("cities")
    cities.add_argument("--country")
    cities.add_argument("--after")
    cities.add_argument("--limit", type=int, default=100)
    history = commands.add_parser("history")
    history.add_argument("--station", required=True)
    history.add_argument("--parameter")
    history.add_argument("--start", required=True)
    history.add_argument("--end", required=True)
    history.add_argument("--cursor")
    history.add_argument("--limit", type=int, default=100)
    return result


def create_producer():
    """Compatibility factory; Kafka configuration lives in KafkaManager."""
    return KafkaManager()


def publish_once(store, limit=1000):
    store.ensure_job("kafka:publisher", "internal", "publisher", {})
    job = store.claim_job("internal", os.urandom(16).hex(), kinds=["publisher"])
    if job is None:
        return 0
    producer = None
    with Lease(store.mongodb, job, 120) as lease:
        try:
            producer = create_producer()
            count = store.publish(producer, limit)
            lease.check()
            store.finish_job(job, now())
            return count
        except Exception as error:
            store.finish_job(job, now(), error=str(error))
            raise
        finally:
            if producer is not None:
                producer.close(timeout=5)


def run(crawler, sources, publish):
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: crawler.stop.set())

    def publisher():
        while not crawler.stop.is_set():
            try:
                count = publish_once(crawler.store)
                LOGGER.info("Kafka acknowledged %s records", count)
                if count < 1000:
                    crawler.stop.wait(5)
            except Exception:
                LOGGER.exception("Kafka unavailable; pending records retained")
                crawler.stop.wait(10)

    thread = threading.Thread(target=publisher, daemon=True) if publish else None
    if thread:
        thread.start()
    try:
        crawler.run(sources)
    finally:
        crawler.stop.set()
        if thread:
            thread.join(timeout=40)


def enqueue_backfill(store, settings, start, end):
    if not start < end <= now():
        raise ValueError("require start < end <= current UTC time")
    count = 0
    for sensor in store.iter_sensors():
        identity = "openaq:backfill:" + digest(
            [sensor["_id"], timestamp(start), timestamp(end)]
        )
        store.ensure_job(
            identity,
            "openaq",
            "backfill",
            {
                "sensor_id": sensor["source_id"],
                "location_id": sensor["location_id"],
                "start": start,
                "end": end,
            },
            priority=5,
        )
        count += 1
    return {"queued_sensor_jobs": count, "start": start, "end": end}


def main(argv=None):
    args = parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    logging.getLogger("kafka").setLevel(logging.WARNING)
    store = None
    try:
        config = load_settings(args.config)
        if args.command == "collect-bounded":
            profile = load_bounded_profile(
                args.profile, history_days=config["openaq"]["history_days"], current=now()
            )
            api_key = os.getenv("OPENAQ_API_KEY", "").strip()
            if not api_key or not config["weather"]["enabled"]:
                raise ValueError("bounded collection requires OPENAQ_API_KEY and enabled weather")
        store = Store()
        store.initialize()
        output = None
        failed = False
        if args.command == "init-db":
            output = {
                "database": store.mongodb.db.name,
                "schema_version": 2,
                "status": "ready",
            }
        elif args.command == "status":
            output = store.status()
        elif args.command == "recover":
            allow_new_jobs = not (
                config["openaq"].get("one_station_per_city")
                or config["openaq"].get("pm25_only")
            )
            output = {
                "recovered_responses": recover_pending(
                    store, allow_new_jobs=allow_new_jobs
                )
            }
        elif args.command == "migrate":
            with MongoDB() as legacy:
                output = migrate_envelopes(
                    legacy,
                    store.mongodb,
                    coordinate_precision=config["weather"]["coordinate_precision"],
                    weather_enabled=config["weather"]["enabled"],
                )
        elif args.command == "discover":
            if args.max_pages < 0:
                raise ValueError("max-pages must be nonnegative")
            crawler = Crawler(store, config)
            crawler.bootstrap(["openaq"])
            if args.refresh:
                store.request_job("openaq:catalog", priority=40)
            completed = 0
            while not args.max_pages or completed < args.max_pages:
                result = crawler.tick("openaq", kinds=["catalog"])
                if result is None:
                    break
                if result["status"] == "failed":
                    failed = True
                    break
                completed += 1
            output = {"processed_pages": completed, **store.status()}
        elif args.command in ("run", "poll"):
            crawler = Crawler(store, config)
            sources = (
                ["openaq", "open-meteo"]
                if args.source == "all"
                else ["open-meteo" if args.source == "weather" else "openaq"]
            )
            if "openaq" in sources and not os.getenv("OPENAQ_API_KEY", "").strip():
                raise ValueError("set OPENAQ_API_KEY in .env")
            crawler.bootstrap(sources)
            if args.command == "run":
                run(crawler, sources, args.publish)
                output = {"status": "stopped"}
            else:
                if args.max_jobs < 1:
                    raise ValueError("max-jobs must be positive")
                output = []
                for _ in range(args.max_jobs):
                    results = [crawler.tick(source) for source in sources]
                    output.extend(result for result in results if result is not None)
                    if all(result is None for result in results):
                        break
                failed = any(result["status"] == "failed" for result in output)
        elif args.command == "collect-bounded":
            with (
                closing(HTTPClient("openaq", store, api_key)) as aq_http,
                closing(HTTPClient("open-meteo", store)) as weather_http,
            ):
                openaq = OpenAQ(aq_http, config["openaq"]["page_size"])
                output = collect_bounded(profile, store, config, openaq, weather_http)
            failed = output["status"] == "partial"
        elif args.command == "backfill":
            end = (
                utc_time(args.end, "end")
                if args.end
                else now().replace(minute=0, second=0, microsecond=0)
            )
            start = (
                utc_time(args.start, "start")
                if args.start
                else end - timedelta(days=config["openaq"]["history_days"])
            )
            output = enqueue_backfill(store, config["openaq"], start, end)
        elif args.command == "publish":
            if not 1 <= args.limit <= 1000:
                raise ValueError("limit must be 1..1000")
            output = {"published": publish_once(store, args.limit)}
        elif args.command == "cities":
            with MongoDB() as serving:
                output = serving.list_cities(
                    args.country, after=args.after, limit=args.limit
                )
        elif args.command == "history":
            with MongoDB() as serving:
                output = serving.get_measurements(
                    args.station,
                    utc_time(args.start, "start"),
                    utc_time(args.end, "end"),
                    parameter=args.parameter,
                    cursor=args.cursor,
                    limit=args.limit,
                )
        print(
            json.dumps(
                output,
                ensure_ascii=False,
                indent=2,
                default=lambda value: (
                    timestamp(value) if isinstance(value, datetime) else str(value)
                ),
            )
        )
        return 1 if failed else 0
    except Exception as error:
        LOGGER.error("%s", error)
        return 1
    finally:
        if store is not None:
            store.close()


if __name__ == "__main__":
    raise SystemExit(main())
