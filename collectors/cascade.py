"""Which tier of the PM2.5 cascade serves each city right now.

For every city grid point (an enabled weather job) the report checks, in order:

1. OpenAQ: the newest usable latest-snapshot of the linked OpenAQ station;
2. WAQI: the newest reading of the nearest WAQI station (within the radius);
3. Open-Meteo Air Quality: the newest modeled hour (always available when enabled).

A tier is fresh when its newest hour ended at most ``stale_hours`` ago. The city
is served by the first fresh tier; the report lists the cities each tier adds.
Read-only: it reads collector state and calls no API.
"""

from datetime import UTC, datetime, timedelta

from streaming.measurements import timestamp, utc_time

TIERS = ("openaq", "waqi", "open-meteo-aq")


def _aware(value):
    if value is None:
        return None
    if isinstance(value, str):
        return utc_time(value, "time")
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def city_points(db):
    """``[{location_id, name, country_code, openaq_station}]`` of enabled weather jobs."""
    openaq_by_location = {}
    for row in db.station_weather.find({}, {"station_id": 1, "weather_location_id": 1}):
        station = str(row.get("station_id", ""))
        if station.startswith("openaq:"):
            openaq_by_location.setdefault(row["weather_location_id"], station)
    points = []
    jobs = db.collector_jobs.find(
        {"source": "open-meteo", "kind": "weather", "enabled": True}, {"payload": 1})
    for job in sorted(jobs, key=lambda j: j["_id"]):
        location_id = job["payload"]["location_id"]
        station_id = openaq_by_location.get(location_id)
        station = (db.stations.find_one({"_id": station_id},
                                        {"name": 1, "locality": 1, "country_code": 1})
                   if station_id else None) or {}
        points.append({
            "location_id": location_id,
            "name": station.get("locality") or station.get("name") or location_id,
            "country_code": station.get("country_code"),
            "openaq_station": station_id,
        })
    return points


def newest_hours(db, point):
    """Newest hour end per tier for one city point (``None`` when absent)."""
    newest = dict.fromkeys(TIERS)
    if point["openaq_station"]:
        for row in db.collector_latest.find(
                {"station_id": point["openaq_station"], "parameter": "pm25"},
                {"observed_at": 1, "value": 1}):
            value = row.get("value")
            if value is None or value < 0:
                continue
            observed = _aware(row["observed_at"])
            if newest["openaq"] is None or observed > newest["openaq"]:
                newest["openaq"] = observed
    waqi = db.control.find_one({"_id": f"waqi:{point['location_id']}"}) or {}
    newest["waqi"] = _aware(waqi.get("last_period_end"))
    modeled = db.control.find_one({"_id": f"air_quality:{point['location_id']}"}) or {}
    if modeled.get("completed_until") and modeled.get("records"):
        newest["open-meteo-aq"] = _aware(modeled["completed_until"]).replace(
            minute=0, second=0, microsecond=0)
    return newest


def classify(points, newest_by_location, *, now=None, stale_hours=3):
    """Serving tier per city and the cities each tier adds to the coverage."""
    now = now or datetime.now(UTC)
    cutoff = now - timedelta(hours=stale_hours)
    rows, adds = [], {tier: [] for tier in (*TIERS, "uncovered")}
    for point in points:
        newest = newest_by_location[point["location_id"]]
        fresh = {tier: bool(newest[tier] and newest[tier] >= cutoff) for tier in TIERS}
        tier = next((t for t in TIERS if fresh[t]), "uncovered")
        adds[tier].append(point["name"])
        rows.append({
            **point,
            "serving_tier": tier,
            "fresh": fresh,
            "newest_hour_end": {t: timestamp(v) if v else None for t, v in newest.items()},
        })
    covered = len(points) - len(adds["uncovered"])
    return {
        "generated_at": timestamp(now),
        "stale_hours": stale_hours,
        "summary": {
            "cities": len(points),
            "served_by_openaq": len(adds["openaq"]),
            "added_by_waqi": len(adds["waqi"]),
            "added_by_open_meteo": len(adds["open-meteo-aq"]),
            "uncovered": len(adds["uncovered"]),
            "openaq_only_coverage_percent": (
                100 * len(adds["openaq"]) / len(points) if points else None),
            "cascade_coverage_percent": 100 * covered / len(points) if points else None,
        },
        "cities_by_tier": adds,
        "cities": rows,
    }


def cascade_report(db, *, now=None, stale_hours=3):
    points = city_points(db)
    newest = {point["location_id"]: newest_hours(db, point) for point in points}
    return classify(points, newest, now=now, stale_hours=stale_hours)
