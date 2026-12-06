# Security

## Known findings in git history

Secret scanners that read the full history will flag the items below.
Each one was checked and is not usable. Do not report them again.

| Commit | Path | What a scanner sees | Status |
|---|---|---|---|
| `c73cbcdf2c76cb7351d22074446e5b7c0ccfd7bc` (2026-01-04) | `conf/settings.py` | An Airtable personal access token (`AIRTABLE_API_KEY = "pat…"`) | Revoked. Airtable rejects it with HTTP 401 (checked 2026-12-01 and 2026-12-06). The current code reads the key from `DATAFLOWS_AIRTABLE_APIKEY`. See kolzchut/kz#702. |
