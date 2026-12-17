"""Stage a finite selection of OpenAQ history and its mapped weather locations."""

from collectors.bounded_profile import BoundedProfile
from collectors.service import collect_sensor, stage_weather
from collectors.weather import fetch_weather
from models import digest, timestamp, utc_time
from streaming.measurements import PM25_UNIT_FACTORS


def _catalog_sensors(payload, location_id):
    if (not isinstance(payload, dict) or type(payload.get("id")) is not int
            or payload["id"] != location_id):
        raise ValueError("OpenAQ returned a different station than requested")
    sensors = payload.get("sensors")
    if not isinstance(sensors, list):
        raise ValueError("OpenAQ station detail is missing its sensor list")
    by_id = {}
    for sensor in sensors:
        if (not isinstance(sensor, dict) or type(sensor.get("id")) is not int
                or not isinstance(sensor.get("parameter"), dict)
                or not isinstance(sensor["parameter"].get("name"), str)):
            raise ValueError("OpenAQ station detail contains invalid sensor metadata")
        if sensor["id"] in by_id:
            raise ValueError("OpenAQ station detail contains a duplicate sensor ID")
        by_id[sensor["id"]] = sensor["parameter"]
    return by_id


def _sensor_exclusion(parameter):
    if parameter is None:
        return "sensor is absent from the selected station"
    if parameter["name"] != "pm25":
        return "sensor does not report PM2.5"
    unit = parameter.get("units")
    if not isinstance(unit, str) or unit not in PM25_UNIT_FACTORS:
        return "sensor unit is missing or unsupported for PM2.5"
    return None


def collect_bounded(profile: BoundedProfile, store, config, openaq, weather_http):
    selected, excluded, backlogged, weather = [], [], [], []
    mapped_stations = {}
    weather_settings = config["weather"]
    precision = weather_settings["coordinate_precision"]
    for selection in profile.stations:
        station_id = f"openaq:{selection.location_id}"
        try:
            payload = openaq.one(f"locations/{selection.location_id}")
            parameters = _catalog_sensors(payload, selection.location_id)
        except (ValueError, RuntimeError) as error:
            backlogged.append({"source": "openaq", "station_id": station_id, "reason": str(error)})
            continue
        if payload.get("isMobile") is not False:
            excluded.append({"station_id": station_id, "reason": "station is not confirmed stationary"})
            continue

        sensors = []
        for sensor_id in selection.sensor_ids:
            identity = {"station_id": station_id, "sensor_id": f"openaq:{sensor_id}"}
            reason = _sensor_exclusion(parameters.get(sensor_id))
            if reason:
                excluded.append({**identity, "reason": reason})
            else:
                sensors.append((sensor_id, identity))
        if not sensors:
            continue

        station = store.save_station(payload)
        store.enqueue_catalog("station_metadata", payload, weather_enabled=True, coordinate_precision=precision)
        weather_id = store.save_weather_location(station, precision)
        if weather_id is None:
            backlogged.append({"source": "open-meteo", "station_id": station_id,
                               "reason": "station has no valid weather mapping"})
        else:
            mapped_stations.setdefault(weather_id, []).append(station_id)

        for sensor_id, identity in sensors:
            sensor = {"sensor_id": sensor_id, "location_id": selection.location_id}
            key = "openaq:bounded:" + digest([identity, timestamp(profile.start), timestamp(profile.end)])
            previous = store.progress(key)
            cursor = max(profile.start, previous["completed_until"]) if previous else profile.start
            entry = {**identity, "resume_from": timestamp(cursor)}
            selected.append(entry)
            try:
                counts = collect_sensor(openaq, store, sensor, cursor, profile.end,
                                        config["openaq"]["window_hours"], key, bounded=True)
            except (ValueError, RuntimeError) as error:
                previous = store.progress(key)
                until = previous["completed_until"] if previous else profile.start
                backlogged.append({"source": "openaq", **identity,
                                   "completed_until": timestamp(until), "reason": str(error)})
            else:
                entry.update(counts, completed_until=timestamp(profile.end))

    for location_id, stations in mapped_stations.items():
        location = store.get_weather_location(location_id)
        if location is None:
            backlogged.append({"source": "open-meteo", "location_id": location_id,
                               "station_ids": stations, "reason": "mapped weather location is missing"})
            continue
        location = {**location, "station_ids": sorted(stations)}
        try:
            response = fetch_weather(weather_http, location, weather_settings)
            envelopes = stage_weather(store, response, location, weather_settings["model"])
        except (ValueError, RuntimeError) as error:
            backlogged.append({"source": "open-meteo", "location_id": location_id,
                               "station_ids": stations, "reason": str(error)})
        else:
            in_window = sum(
                profile.start <= utc_time(row["valid_time"], "valid_time") < profile.end
                for row in envelopes
            )
            weather.append({"location_id": location_id, "station_ids": location["station_ids"],
                            "fetched_at": timestamp(response.collected_at), "records": len(envelopes),
                            "records_in_pm25_window": in_window})

    return {"status": "partial" if excluded or backlogged else "complete",
            "start": timestamp(profile.start), "end": timestamp(profile.end),
            "selected": selected, "excluded": excluded, "backlogged": backlogged, "weather": weather}
