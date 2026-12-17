# Changelog

## Unreleased

- TR (226), TBF (253) and other period series: BCB gives each value for a
  period (`data` to `dataFim`) and moves periods whose start day does not exist
  (e.g. 31 June) to the 1st of the next month, so one date can hold 2 to 4
  values. The client kept whichever row came last; it now keeps the standard
  one-month period (the one that ends last) on purpose, and logs how many
  periods it dropped.
- Fixed `get_series()` failing for a whole series when one 10-year download
  chunk falls before the series starts (for example IBC-Br, id 24364, requested
  from 1990). The data API answers such a chunk with HTTP 404 "Value(s) not
  found"; the client now treats it as an empty chunk.
- An unknown series id no longer costs three retries. The data API answers it
  with HTTP 200 and an HTML "Requisição inválida" page after about 30 seconds;
  the client now reports it as not found after the first reply.

## 0.2.1 (2026-12-15)

Migration of live SGS catalog search to BCB's new OData v4 API (Comunicado BCB nº 46.468).

- Migrated `BCBClient.search_catalog()` from the retired legacy HTML form at
  `www3.bcb.gov.br/sgspub/localizarseries/localizarSeries.do` to the new SGS
  OData v4 `Series` endpoint (`https://www3.bcb.gov.br/sgspub/rest/odata/Series`).
- Replaced `SGS_SEARCH_URL` and `SGS_SEARCH_HOME` in `bcb_mcp.config` with
  `SGS_ODATA_URL`, removing session-cookie handling and HTML table parsing.
- Added direct numeric ID lookup (`Codigo eq <id>`), multi-word filtering
  (`contains(tolower(Nome),...)`), active-first ordering (`Situacao asc,Codigo asc`),
  Portuguese-to-English frequency normalization, and `status` / `name_pt` fields
  on online catalog matches.
- Updated `scripts/build_dictionary.py --refresh` to query series by ID via
  SGS OData and refresh `name_pt` and `frequency`.
- Updated tool descriptions, hints, and documentation to note that the live
  BCB-SGS OData catalog uses Portuguese series names.

## 0.2.0 (2026-11-21)

New analytical tools, Boletim Focus market expectations, and engine-level hardening.

- Added `get_focus_expectations` backed by BCB's Olinda OData API (`annual`,
  `monthly`, `quarterly`, `inflation_12m`, and `selic_meetings` horizons), with
  English/Portuguese indicator aliases and `latest_by_reference` summaries.
- Added `get_macro_snapshot` for one-call Brazilian macro dashboards across
  curated presets (`overview`, `inflation`, `rates_and_fx`, `activity`,
  `fiscal`, `external`).
- Added optional `resample` (`monthly`, `quarterly`, `annual`), `agg` (`last`,
  `mean`, `sum`, `compound`), and `transform` (`diff`, `pct_change`, `yoy`,
  `acc12m`, `index100`) parameters to `get_series`.
- Enriched `get_series_stats` with `prev_obs`/`prev_value`, period-over-period
  changes, YoY values and changes, `median`, `std`, `min_date`, and `max_date`.
- Made tail refresh frequency-aware (3d daily, 14d weekly, 60d monthly, 120d
  quarterly, 400d annual) so newly released monthly/quarterly observations are
  never missed.
- Hardened `query_cache` with engine-level DuckDB sandboxing
  (`allowed_directories`, `enable_external_access = false`,
  `lock_configuration = true`).
- Parallelized 10-year chunk downloads in `BCBClient.fetch_series` and switched
  `__version__` to read from `importlib.metadata`.

## 0.1.1 (2026-11-10)

Fixes found while reviewing the first release.

- `BCB_MCP_TIMEOUT` and `BCB_MCP_MAX_CONCURRENCY` are now actually applied (the
  client was hard-coding 60s and 4 concurrent requests).
- A `last_date` in the future is clamped to today, so a request such as
  `last_date=2026-12-31` can no longer mark future dates as covered and freeze
  the series until that date.
- Requests that reach the present revalidate the last few days once the cached
  copy is old enough (`BCB_MCP_TAIL_REFRESH_DAYS` / `..._MINUTES`), picking up new
  observations and BCB revisions.
- Cache writes take a cross-process file lock and use unique temporary files, so
  several MCP clients can share `~/.cache/bcb-mcp` safely.
- `get_series` rows are compact (`ref_date`, `value`, `series_id`); metadata is
  returned once per series. The default `max_rows` drops from 5,000 to 1,000
  (a 5-year daily series was ~66k tokens of JSON).
- `format_data="wide"` disambiguates duplicate series names instead of silently
  overwriting a column, and reports a `warnings` entry.
- Unexpected exceptions are no longer converted into per-series "failures";
  only `BCBError` is isolated.
- `query_cache` strips string literals before checking keywords, so aliases such
  as `"set time"` work, and the blocklist now covers `read_text`, `read_csv`,
  `read_parquet`, `glob`, `SET`, and other file/system functions.
- Dictionary 1.1.0: 151 series, adding IPCA accumulated in 12 months (13522),
  core IPCA EX0 (11427) and smoothed trimmed-mean core (4466), plus Portuguese
  aliases such as `dívida pública` and `taxa de câmbio`. Multi-word queries now
  ignore function words.

## 0.1.0 (2026-11-10)

- First release.
- MCP server for the BCB-SGS time series API (STDIO, Streamable HTTP and SSE).
- Curated dictionary of ~150 Brazilian macro series with Portuguese and English
  aliases, categories, units, frequencies and descriptions.
- `search_series` searches the dictionary offline and, optionally, the live BCB
  catalog (paginated, session-aware).
- `get_series` mirrors `GetBCBData::gbcbd_get_series`: multiple ids, long/wide
  output, chunked downloads for spans longer than the 10-year API limit,
  retries with exponential backoff, and per-series failure reporting.
- Parquet cache with coverage tracking (only missing ranges are downloaded),
  one parquet file per executed query, and cached catalog searches.
- `query_cache` runs read-only DuckDB SQL over `cached_series`,
  `cached_queries` and `series_metadata`.
- `get_series_stats` returns compact summaries for LLM-friendly answers.
- MCP resources for the dictionary and cache status, plus `macro_briefing` and
  `compare_series` prompts.
