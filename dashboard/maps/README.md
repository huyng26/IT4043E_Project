# Local map data

The monitoring map ships a generalized land outline. Marker positions come from
the station catalog API. The browser does not need a map tile provider.

The outline is adapted from Natural Earth's
[1:50 million land polygons](https://github.com/nvkelso/natural-earth-vector/blob/ca96624a56bd078437bca8184e78163e5039ad19/geojson/ne_50m_land.geojson)
at commit `ca96624a56bd078437bca8184e78163e5039ad19`. Natural Earth distributes
the data in the [public domain](https://www.naturalearthdata.com/about/terms-of-use/).

After downloading that GeoJSON from the upstream repository, regenerate the
same asset from the repo root:

```sh
python3 dashboard/maps/prepare_land.py ne_50m_land.geojson dashboard/public/maps/world-land.json
```

The script keeps the land geometry and removes source properties. It writes
one polygon per line and rounds coordinates to four decimal places. This is
a contextual world outline. It does not identify streets or administrative
boundaries.
