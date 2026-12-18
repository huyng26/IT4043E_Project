"""Reduce the Natural Earth land GeoJSON to one browser-ready MultiPolygon."""

import argparse
import json
from pathlib import Path


def write_land(source: Path, target: Path) -> None:
    layer = json.loads(source.read_text(encoding="utf-8"))
    if layer["type"] != "FeatureCollection":
        raise ValueError("expected Natural Earth's land feature collection")

    polygons = []
    for feature in layer["features"]:
        geometry = feature["geometry"]
        kind = geometry["type"]
        if kind == "Polygon":
            polygons.append(geometry["coordinates"])
        elif kind == "MultiPolygon":
            polygons.extend(geometry["coordinates"])
        else:
            raise ValueError(f"expected land polygons, got {kind}")

    # One polygon per line keeps the asset reviewable without spreading the
    # coordinate arrays across thousands of extra lines.
    rendered = []
    for polygon in polygons:
        rings = [
            [[round(lon, 4), round(lat, 4)] for lon, lat in ring]
            for ring in polygon
        ]
        rendered.append(json.dumps(rings, separators=(",", ":"), allow_nan=False))

    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        '{"type":"MultiPolygon","coordinates":[\n' + ",\n".join(rendered) + "\n]}\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    write_land(args.source, args.target)
