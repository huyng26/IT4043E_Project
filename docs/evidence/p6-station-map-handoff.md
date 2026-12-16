# Monitoring station map handoff

This UI slice starts at `main` commit `5bfcfc8`. Checks were run on
2026-12-17 with the existing FastAPI demo and test fixtures.

The Monitoring tab renders one map marker per distinct valid location in the
scoped station catalog. A marker opens the station's existing monitoring views.
A marker shared by colocated stations opens a choice list. Pointer and keyboard
users can make the same selections.

The map displays the selected station's geographic coordinates and latest
usable PM2.5. Search and country filters affect marker visibility. Stations
without valid coordinates remain available from the station selector.
Refreshing the same catalog preserves the viewport.

The [local basemap](../../dashboard/maps/README.md) uses Natural Earth land
geometry. It does not require external browser map requests.

| Check | Result |
| --- | --- |
| `npm run check`, `npm test`, `npm run build` | TypeScript and production build passed; 32 tests passed |
| `python -m unittest discover -s tests -p test_api_routes.py -q` | 34 tests passed |
| Rebuild the land file from the pinned source | Byte-for-byte match |
| Chromium at 1,280 and 375 px with Vite and FastAPI demo | Passed marker placement, popup selection, keyboard activation, zero readings, viewport refresh, filters and run isolation |

The acceptance checks used synthetic stations passed through the product API.
The dashboard uses the same fields for real catalog data. The branch does not
change the API or MongoDB schemas. Cluster validation still needs a real station
catalog and a published live or experiment generation.
