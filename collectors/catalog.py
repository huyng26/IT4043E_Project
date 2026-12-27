"""Global catalog ingestion: every API location, including missing city metadata."""

import logging
from datetime import timedelta

from collectors.air_quality import modeled_station
from collectors.storage import now
from streaming.measurements import digest, timestamp

LOGGER = logging.getLogger(__name__)


def station_city_key(station):
    cc = (station.get("country_code") or "").strip().upper() or "UNKNOWN"
    loc = (station.get("locality") or "").strip().casefold()
    return f"city:{cc}:{loc}" if loc else f"country:{cc}"


def pm25_sensor_ids(station_or_payload):
    provider = station_or_payload.get("provider_payload")
    sensors = (
        provider.get("sensors")
        if isinstance(provider, dict) and "sensors" in provider
        else station_or_payload.get("sensors")
    ) or []
    ids = []
    for sensor in sensors:
        if not isinstance(sensor, dict) or type(sensor.get("id")) is not int:
            continue
        param = sensor.get("parameter")
        name = (param.get("name") if isinstance(param, dict) else None) or ""
        if name.strip().lower() == "pm25":
            ids.append(sensor["id"])
    return sorted(ids)


def station_last_utc(station):
    provider = station.get("provider_payload")
    source = provider if isinstance(provider, dict) else station
    dt_last = source.get("datetimeLast")
    if isinstance(dt_last, dict):
        value = dt_last.get("utc")
        return value if isinstance(value, str) else ""
    return ""


def select_city_stations(stations, *, cutoff_iso=None):
    """Pick the single best active non-mobile PM2.5 station per city (country fallback)."""
    chosen = {}
    for station in stations:
        is_mobile = station.get("is_mobile")
        if is_mobile is None:
            is_mobile = station.get("isMobile", False)
        if is_mobile is not False:
            continue
        sensor_ids = pm25_sensor_ids(station)
        if not sensor_ids:
            continue
        last_utc = station_last_utc(station)
        if cutoff_iso and last_utc < cutoff_iso:
            continue
        is_monitor = station.get("is_monitor", station.get("isMonitor"))
        raw_id = station.get("source_id", station.get("id")) or 0
        score = (1 if is_monitor else 0, last_utc, -int(raw_id))
        key = station_city_key(station)
        if key not in chosen or score > chosen[key][0]:
            chosen[key] = (score, station, sensor_ids[0])
    return [(key, item[1], item[2]) for key, item in chosen.items()]


def ensure_air_quality(store, config, location_id, station=None):
    """Modeled PM2.5 station + poll job for one weather grid point (if enabled)."""
    settings = config.get("air_quality") or {}
    if not settings.get("enabled") or not location_id:
        return None
    location = store.get_weather_location(location_id)
    if location is None:
        return None
    payload = modeled_station(location, settings["domain"], station)
    existing = store.get_station(payload["station_id"])
    if existing is None or existing.get("provider_payload") != payload:
        store.save_grid_station(payload)
        store.enqueue_catalog("grid_station_metadata", payload)
    job_id = f"air_quality:{location_id}"
    store.ensure_job(
        job_id,
        "open-meteo",
        "air_quality",
        {"location_id": location_id},
        priority=20,
        enabled=True,
    )
    return job_id


def origin_summary(station):
    """City labels a linked WAQI/modeled station inherits from its OpenAQ station."""
    if not station:
        return None
    return {
        key: station.get(key)
        for key in ("_id", "name", "locality", "country_code", "city_id", "timezone")
    }


def ensure_waqi(store, config, location_id, station=None):
    """Hourly WAQI nearest-station job for one city grid point (if enabled)."""
    if not (config.get("waqi") or {}).get("enabled") or not location_id:
        return None
    job_id = f"waqi:{location_id}"
    store.ensure_job(
        job_id,
        "waqi",
        "feed",
        {"location_id": location_id, "origin": origin_summary(station)},
        priority=25,
        enabled=True,
    )
    return job_id


def register_parameter(store, parameter, config=None):
    store.save_parameter(parameter)
    store.enqueue_catalog("parameter_metadata", parameter)
    pm25_only = bool((config or {}).get("openaq", {}).get("pm25_only", False))
    param_name = (parameter.get("name") or "").strip().lower()
    if pm25_only and param_name != "pm25":
        return
    store.ensure_job(
        f"openaq:latest:{parameter['id']}",
        "openaq",
        "latest",
        {"parameter": parameter},
        priority=35 if pm25_only else 30,
    )


def register_station(store, payload, config, generation=None):
    station = store.save_station(payload, generation)
    store.enqueue_catalog(
        "station_metadata",
        payload,
        weather_enabled=config["weather"]["enabled"],
        coordinate_precision=config["weather"]["coordinate_precision"],
    )
    aq_cfg = config.get("openaq", {})
    pm25_only = bool(aq_cfg.get("pm25_only", False))
    one_per_city = bool(aq_cfg.get("one_station_per_city", False))
    if one_per_city:
        # Selected city stations and their weather jobs are reconciled in sync_city_selection.
        return station
    pm_sensors = set(pm25_sensor_ids(payload))
    for sensor in payload.get("sensors", []):
        if pm25_only and sensor["id"] not in pm_sensors:
            continue
        store.ensure_job(
            f"openaq:sensor:{sensor['id']}",
            "openaq",
            "sensor",
            {
                "sensor_id": sensor["id"],
                "location_id": payload["id"],
            },
            priority=25 if pm25_only else 10,
        )
    if config["weather"]["enabled"] and (not pm25_only or pm_sensors):
        location_id = store.save_weather_location(
            station, config["weather"]["coordinate_precision"]
        )
        if location_id:
            store.ensure_job(
                f"weather:{location_id}",
                "open-meteo",
                "weather",
                {"location_id": location_id},
            )
            ensure_air_quality(store, config, location_id, station)
            ensure_waqi(store, config, location_id, station)
    return station


def sync_city_selection(store, config):
    """Reconcile active sensor/weather/latest jobs to PM2.5 (and 1-station-per-city if enabled)."""
    aq_cfg = config.get("openaq", {})
    pm25_only = bool(aq_cfg.get("pm25_only", False))
    one_per_city = bool(aq_cfg.get("one_station_per_city", False))
    if not (pm25_only or one_per_city):
        return None
    db = store.mongodb.db
    active_days = aq_cfg.get("active_within_days", 0) or 0
    cutoff_iso = (
        timestamp(now() - timedelta(days=active_days)) if active_days > 0 else None
    )
    projection = {
        "_id": 1,
        "source_id": 1,
        "name": 1,
        "city_id": 1,
        "timezone": 1,
        "country_code": 1,
        "locality": 1,
        "is_mobile": 1,
        "is_monitor": 1,
        "geo": 1,
        "parameter_names": 1,
        "provider_payload.datetimeLast.utc": 1,
        "provider_payload.sensors": 1,
    }
    query = {"source": "openaq", "is_mobile": False, "parameter_names": "pm25"}
    if aq_cfg.get("station_ids"):  # Follow only these stations; empty means every city.
        query["_id"] = {"$in": list(aq_cfg["station_ids"])}
    candidates = db.stations.find(query, projection).batch_size(500)
    if one_per_city:
        selected = select_city_stations(candidates, cutoff_iso=cutoff_iso)
    else:
        selected = []
        for station in candidates:
            if cutoff_iso and station_last_utc(station) < cutoff_iso:
                continue
            for sensor_id in pm25_sensor_ids(station):
                selected.append((station_city_key(station), station, sensor_id))

    station_ids = list({station["_id"] for _, station, _ in selected})
    existing_weather = {
        row["_id"]: row.get("weather_location_id")
        for row in db.station_weather.find(
            {"_id": {"$in": station_ids}}, {"_id": 1, "weather_location_id": 1}
        )
    }

    weather_enabled = bool(config["weather"]["enabled"])
    precision = config["weather"]["coordinate_precision"]
    selected_sensor_job_ids = set()
    selected_weather_job_ids = {
        f"weather:{loc['location_id']}"
        for loc in config["weather"].get("locations", [])
    }
    selected_aq_job_ids, selected_waqi_job_ids = set(), set()
    for loc in config["weather"].get("locations", []):
        job_id = ensure_air_quality(store, config, loc["location_id"])
        if job_id:
            selected_aq_job_ids.add(job_id)
        job_id = ensure_waqi(store, config, loc["location_id"])
        if job_id:
            selected_waqi_job_ids.add(job_id)
    weather_metadata_enqueued = 0
    handled_stations = set()

    for _, station, sensor_id in selected:
        sensor_job_id = f"openaq:sensor:{sensor_id}"
        selected_sensor_job_ids.add(sensor_job_id)
        store.ensure_job(
            sensor_job_id,
            "openaq",
            "sensor",
            {
                "sensor_id": sensor_id,
                "location_id": station["source_id"],
            },
            priority=25,
            enabled=True,
        )
        if weather_enabled and station["_id"] not in handled_stations:
            handled_stations.add(station["_id"])
            loc_id = store.save_weather_location(station, precision)
            if loc_id:
                selected_weather_job_ids.add(f"weather:{loc_id}")
                store.ensure_job(
                    f"weather:{loc_id}",
                    "open-meteo",
                    "weather",
                    {"location_id": loc_id},
                    priority=20,
                    enabled=True,
                )
                aq_job = f"air_quality:{loc_id}"
                if aq_job not in selected_aq_job_ids:
                    # First selected station of a grid cell names its modeled point.
                    aq_job = ensure_air_quality(store, config, loc_id, station)
                    if aq_job:
                        selected_aq_job_ids.add(aq_job)
                if f"waqi:{loc_id}" not in selected_waqi_job_ids:
                    waqi_job = ensure_waqi(store, config, loc_id, station)
                    if waqi_job:
                        selected_waqi_job_ids.add(waqi_job)
                if existing_weather.get(station["_id"]) != loc_id:
                    full = db.stations.find_one(
                        {"_id": station["_id"]}, {"provider_payload": 1}
                    )
                    if full and isinstance(full.get("provider_payload"), dict):
                        store.enqueue_catalog(
                            "station_metadata",
                            full["provider_payload"],
                            weather_enabled=True,
                            coordinate_precision=precision,
                        )
                        weather_metadata_enqueued += 1

    sensor_reconcile = store.reconcile_enabled_jobs(
        source="openaq",
        kinds=["sensor"],
        keep_ids=selected_sensor_job_ids,
        priority=25,
    )
    station_reconcile = {"enabled": 0, "disabled": 0}
    if one_per_city:
        station_reconcile = store.reconcile_enabled_jobs(
            source="openaq",
            kinds=["station"],
            keep_ids=[],
        )
    latest_reconcile = {"enabled": 0, "disabled": 0}
    if pm25_only:
        pm_params = list(
            db.parameters.find(
                {"name": {"$regex": "^pm25$", "$options": "i"}}, {"source_id": 1}
            )
        )
        if pm_params:
            keep_latest = [
                f"openaq:latest:{doc['source_id']}"
                for doc in pm_params
                if doc.get("source_id") is not None
            ]
            latest_reconcile = store.reconcile_enabled_jobs(
                source="openaq",
                kinds=["latest"],
                keep_ids=keep_latest,
                priority=35,
            )
    weather_reconcile = store.reconcile_enabled_jobs(
        source="open-meteo",
        kinds=["weather"],
        keep_ids=selected_weather_job_ids if weather_enabled else [],
        priority=20,
    )
    aq_enabled = weather_enabled and bool(
        (config.get("air_quality") or {}).get("enabled")
    )
    air_quality_reconcile = store.reconcile_enabled_jobs(
        source="open-meteo",
        kinds=["air_quality"],
        keep_ids=selected_aq_job_ids if aq_enabled else [],
        priority=20,
    )
    waqi_enabled = weather_enabled and bool((config.get("waqi") or {}).get("enabled"))
    waqi_reconcile = store.reconcile_enabled_jobs(
        source="waqi",
        kinds=["feed"],
        keep_ids=selected_waqi_job_ids if waqi_enabled else [],
        priority=25,
    )
    summary = {
        "selected_stations": len(station_ids),
        "selected_waqi_points": len(selected_waqi_job_ids),
        "waqi_jobs": waqi_reconcile,
        "selected_air_quality_points": len(selected_aq_job_ids),
        "air_quality_jobs": air_quality_reconcile,
        "selected_sensors": len(selected_sensor_job_ids),
        "selected_weather_locations": len(selected_weather_job_ids),
        "sensor_jobs": sensor_reconcile,
        "station_jobs": station_reconcile,
        "latest_jobs": latest_reconcile,
        "weather_jobs": weather_reconcile,
        "weather_metadata_enqueued": weather_metadata_enqueued,
    }
    LOGGER.info("Reconciled collector city selection: %s", summary)
    return summary


def sync_catalog(client, store, config, job, page_budget=1):
    """One bounded unit of a resumable complete global scan, without geographic filters."""
    checkpoint = dict(job["checkpoint"])
    phase = checkpoint.get("phase", "parameters")
    page_number = checkpoint.get("next_page", 1)
    generation = checkpoint.get("generation", job["_id"] + ":" + now().isoformat())
    count = checkpoint.get("records", 0)
    used = 0
    for response in client.pages(
        phase,
        start_page=page_number,
        previous_fingerprint=checkpoint.get("last_page_hash"),
        **({"order_by": "id", "sort_order": "asc"} if phase == "locations" else {}),
    ):
        for payload in response.payload["results"]:
            if phase == "parameters":
                register_parameter(store, payload, config)
            else:
                register_station(store, payload, config, generation)
            count += 1
        page_number = response.payload.get("meta", {}).get("page", page_number) + 1
        checkpoint = {
            "phase": phase,
            "next_page": page_number,
            "generation": generation,
            "records": count,
            "last_page_hash": digest(response.payload["results"]),
        }
        store.checkpoint_job(job, checkpoint)
        used += 1
        # A page is committed before yielding quota/time to other due sensors.
        if used >= page_budget and not is_last_page(response, client.page_size):
            return checkpoint, False
        if is_last_page(response, client.page_size):
            break
    if phase == "parameters":
        return {
            "phase": "locations",
            "next_page": 1,
            "generation": generation,
            "records": count,
        }, False
    if config.get("openaq", {}).get("one_station_per_city") or config.get(
        "openaq", {}
    ).get("pm25_only"):
        sync_city_selection(store, config)
    store.complete(
        "catalog:openaq", now(), generation=generation, records=count, scope="global"
    )
    return {}, True


def is_last_page(response, default_limit):
    meta = response.payload.get("meta") or {}
    rows = response.payload["results"]
    found, limit, page = (
        meta.get("found"),
        meta.get("limit", default_limit),
        meta.get("page", 1),
    )
    return (
        not rows or len(rows) < limit or (type(found) is int and page * limit >= found)
    )
