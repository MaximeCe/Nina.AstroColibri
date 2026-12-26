# Test fixtures — Astro-COLIBRI Kafka alert payloads

Provenance and sanitization notes (AGENTS.md secrets rules apply):

- `kafka_alert_grb.json` — a real Astro-COLIBRI event, copied verbatim from
  the repository's own committed REST test set
  (`Resources/LatestEvents_TestSet.json`, event trigger_id 1306404). The Kafka
  JSON topics carry Astro-COLIBRI's own event JSON structure (one event per
  record; see https://astro-colibri.science/brokerdoc and the SDK's
  `alert.event()` reference), so this is a faithful structural sample of what
  arrives on `astrocolibri.all.JSON`.
- `kafka_alert_sparse.json` — the same event reduced to the fields the
  adapter maps, to exercise optional-field handling.
- `kafka_alert_minimal.json` — minimal payload (identity + coordinates only).
- `kafka_alert_malformed.json` — deliberately broken JSON; the adapter must
  reject it without throwing.

No credentials, tokens or account identifiers appear in any fixture. When a
live smoke test runs with AC_USERNAME/AC_PASSWORD set, captured samples are
written to the test output directory (sanitized) and can replace these
fixtures after review.
