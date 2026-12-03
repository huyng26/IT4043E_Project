# Synthetic multisource snapshot inputs

These files are small contract fixtures, not real measurements or training data.
`outbox.jsonl` contains one OpenAQ-shaped zero PM2.5 reading and one Open-Meteo-
shaped weather vintage with null precipitation and zero wind speed. Envelopes
were built by the existing source adapters with a fixed synthetic fetch time.
`code_version` identifies the base source-adapter revision used for this fixture;
it is not an assertion that the snapshot exporter existed at that revision.

The catalog deliberately leaves cadence unknown. The weather value is valid
before its actual synthetic fetch time, so it is retrospective. No broker
coordinates or source API credentials are included. Stationarity is a fixture
assumption, not evidence about the real station with the same numeric ID.

The commands in `docs/collectors.md` export and verify these files with the
standard library. Use a new output directory each time. Keep this format separate
from plain-envelope PM2.5 JSONL consumed by the legacy quality builder.
