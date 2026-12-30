# Changelog

## 2026.12.30 - 2026-12-30

- Refreshed bullet release assets through 2026-W51 and sentinel assets through 2026-W51.
- Automated weekly data refresh release.

## 2026.12.23 - 2026-12-23

- Refreshed bullet release assets through 2026-W50 and sentinel assets through 2026-W50.
- Automated weekly data refresh release.

## 2026.12.16 - 2026-12-16

- Refreshed bullet release assets through 2026-W49 and sentinel assets through 2026-W49.
- Automated weekly data refresh release.

## 2026.12.9 - 2026-12-09

- Refreshed bullet release assets through 2026-W48 and sentinel assets through 2026-W48.
- Automated weekly data refresh release.

## 2026.12.3 - 2026-12-03

- Refreshed bullet release assets through 2026-W47 and sentinel assets through 2026-W47.
- Automated weekly data refresh release.

## 2026.11.25 - 2026-11-25

- Refreshed bullet release assets through 2026-W46 and sentinel assets through 2026-W46.
- Automated weekly data refresh release.

## 2026.11.18 - 2026-11-18

- Refreshed bullet release assets through 2026-W45 and sentinel assets through 2026-W45.
- Automated weekly data refresh release.

- Requires Python 3.11 or later, polars 1.0 or later and pyarrow 16 or later.
  CI now also tests the lowest declared dependency versions.
- When a year switches to the final annual tables, the refresh release says so
  in the changelog. GitHub release notes now show the changelog entry.
- The release manifest lists both sources: the final annual tables and the
  preliminary weekly reports.
- Older cached data releases are removed after a new one is downloaded; the
  three newest plus the one in use are kept. Configure with
  `JP_IDWR_DB_CACHE_KEEP` or prune by hand with `jp.prune_data_cache()`.
- The README overview diagram is now an SVG.

## 2026.11.11 - 2026-11-11

- Refreshed bullet release assets through 2026-W44 and sentinel assets through 2026-W44.
- Automated weekly data refresh release.

## 2026.11.4 - 2026-11-04

- Refreshed bullet release assets through 2026-W43 and sentinel assets through 2026-W43.
- Automated weekly data refresh release.

## 2026.10.28 - 2026-10-28

- Refreshed bullet release assets through 2026-W42 and sentinel assets through 2026-W42.
- Automated weekly data refresh release.

## 2026.10.21 - 2026-10-21

- Refreshed bullet release assets through 2026-W41 and sentinel assets through 2026-W41.
- Automated weekly data refresh release.

## 2026.10.14 - 2026-10-14

- Refreshed bullet release assets through 2026-W40 and sentinel assets through 2026-W40.
- Automated weekly data refresh release.

## 2026.10.7 - 2026-10-07

- Refreshed bullet release assets through 2026-W39 and sentinel assets through 2026-W39.
- Automated weekly data refresh release.

- Datasets are published only as release assets; `data/parquet` is no longer
  committed. `scripts/fetch_release_data.py` seeds it from the release that
  matches the package version.
- Data refreshes run weekly instead of every two weeks.
- Source availability checks are throttled and retried; only HTTP 404 means a
  week is not yet published.

## 2026.9.30 - 2026-09-30

- Refreshed bullet release assets through 2026-W37 and sentinel assets through 2026-W37.
- Automated bi-weekly data refresh release.

Data changes (historical rows revised; review before comparing with earlier
releases):

- `sentinel` now uses the final annual IDWR tables for every year they cover
  (1999 onwards) and the preliminary weekly reports only after that. Weekly
  counts from preliminary reports are derived only from consistent year-to-date
  totals; `-` is read as 0. New `count_status` column (`annual`, `derived`,
  `inconsistent`, `missing`, `correction`, ...) in `sentinel` and `unified`.
- `unified` uses the annual confirmed tables for every year they cover (2024
  switched from the preliminary reports; totals include late reports).
- Sentinel Pertussis 2012-2017 restored in `unified` (sentinel rows are now
  dropped only for disease-years covered by confirmed data).
- 2020-W53 added to `sex_prefecture`, `place_prefecture` and `unified`.
- `sex_prefecture` female counts are read from the tables instead of derived
  as total minus male (9 values change in 2022-2024).

Code changes:

- Year rollover: the previous year is re-fetched until it reaches its final
  ISO week, and week 53 is fetched.
- PyPI publishing waits for the GitHub release.
- Unreadable source files fail the build instead of dropping a week.
- `merge()` keeps keys for wide frames and joins every frame.
- Release tags are validated before being used as cache paths.
- `version="latest"` falls back to the newest complete cache when offline;
  `get_data()` and the list helpers filter lazily.

## 2026.9.16 - 2026-09-16

- Refreshed bullet release assets through 2026-W36 and sentinel assets through 2026-W36.
- Automated bi-weekly data refresh release.
- Made refresh builds fail closed on missing or unreadable source years.
- Added grain-level release validation, immutable-history signatures, period
  preservation checks, and full shipped-Parquet integrity tests.
- Stopped `get_data()` from hiding download, manifest, and checksum failures
  behind partial or empty fallback datasets.
- Aligned `merge()` and `pivot()` with the current normalized `count` schema.
- Removed stale generated examples and obsolete release helpers.
- Added `JP_IDWR_DB_*` configuration names while retaining `JPINFECT_*`
  compatibility aliases.

## 2026.9.2 - 2026-09-02

- Refreshed bullet release assets through 2026-W34 and sentinel assets through 2026-W34.
- Automated bi-weekly data refresh release.

## 2026.8.19 - 2026-08-19

- Refreshed bullet release assets through 2026-W32 and sentinel assets through 2026-W32.
- Automated bi-weekly data refresh release.

## 2026.8.5 - 2026-08-05

- Refreshed bullet release assets through 2026-W30 and sentinel assets through 2026-W30.
- Automated bi-weekly data refresh release.

## 2026.7.22 - 2026-07-22

- Refreshed bullet release assets through 2026-W28 and sentinel assets through 2026-W28.
- Automated bi-weekly data refresh release.

## 2026.7.8 - 2026-07-08

- Refreshed bullet release assets through 2026-W26 and sentinel assets through 2026-W26.
- Automated bi-weekly data refresh release.

## 2026.6.27 - 2026-06-27

- Refreshed bullet release assets through 2026-W24 and sentinel assets through 2026-W24.
- Automated bi-weekly data refresh release.

## 2026.6.24 - 2026-06-24

- Refreshed bullet release assets through 2026-W24 and sentinel assets through 2026-W24.
- Automated bi-weekly data refresh release.

## 2026.6.10 - 2026-06-10

- Refreshed bullet release assets through 2026-W22 and sentinel assets through 2026-W22.
- Automated bi-weekly data refresh release.

## 2026.5.27 - 2026-05-27

- Refreshed bullet release assets through 2026-W20 and sentinel assets through 2026-W20.
- Automated bi-weekly data refresh release.

## 2026.5.13 - 2026-05-13

- Refreshed bullet release assets through 2026-W17 and sentinel assets through 2026-W17.
- Automated bi-weekly data refresh release.

## 2026.4.29 - 2026-04-29

- Refreshed bullet release assets through 2026-W16 and sentinel assets through 2026-W16.
- Automated bi-weekly data refresh release.

## 2026.4.15 - 2026-04-15

- Refreshed bullet release assets through 2026-W14 and sentinel assets through 2026-W14.
- Automated bi-weekly data refresh release.

## 2026.4.1 - 2026-04-01

- Refreshed bullet release assets through 2026-W12 and sentinel assets through 2026-W12.
- Automated bi-weekly data refresh release.

## 2026.3.26 - 2026-03-26

- Switched automated refresh releases from patch-style semver to CalVer tags.
- Added `version="latest"` data resolution for the Python API, CLI, and direct release asset examples.
- Reduced scheduled refresh cost by gating before setup, rebuilding once, and caching the HTTP download store in GitHub Actions.

## 0.2.6 - 2026-03-26

- Refreshed bullet release assets through 2026-W11 and sentinel assets through 2026-W11.
- Automated bi-weekly data refresh release.

## 0.2.5 - 2026-02-07

- Added language-agnostic release asset tooling: `manifest.json` builder, optional `jp_idwr_db.duckdb`, and `jp-idwr-db-build-assets` CLI.
- Updated release automation to publish parquet tables with `manifest.json` (and DuckDB artifact) as first-class release assets.
- Updated runtime data download to consume `manifest.json` assets, with automatic fallback to legacy `jp_idwr_db-manifest.json` + zip releases.
- Expanded README language-independent usage docs and clarified that pre-`v0.2.5` releases use legacy asset format.

## 0.2.4 - 2026-02-07

- Fixed sentinel (`teitenrui`) `count` values by converting cumulative year-to-date reports into weekly incidence.
- Regenerated `sentinel.parquet` and `unified.parquet` from corrected weekly counts.
- Added tests for cumulative-to-weekly conversion and documented the sentinel counting convention.

## 0.2.3 - 2026-02-06

- Refreshed release data assets from sorted parquet datasets (date/prefecture/category ordering).
- Improved README motivation and practical example narrative.
- Expanded examples with research-oriented `get_data()` workflows.

## 0.2.2 - 2026-02-06

- Fixed PyPI publish command in release workflow for current `uv` (`uv publish dist/*`).

## 0.2.1 - 2026-02-06

- Fixed release workflow validation issue and simplified current publish path to PyPI token-based mode.

## 0.2.0 - 2026-02-06

- Switched packaged data delivery to GitHub Release assets with runtime caching.
- Added checksum-verified data manager and CLI prefetch (`python -m jp_idwr_db data download`).
- Removed parquet payload from wheels and added release asset build/publish workflow.
- Added CI smoke checks for wheel install/runtime data loading and data-manager tests.

## 0.1.0 - 2026-02-06

- First public release under the new package name `jp-idwr-db`.
- Independent data-engineering scope (inspired by `jpinfect`, not API parity).
- Historical + modern IDWR ingestion, including sentinel (`teitenrui`) archives from 2012+.
- Bundled parquet datasets (`sex`, `place`, `bullet`, `sentinel`, `unified`) and Polars-first API.
