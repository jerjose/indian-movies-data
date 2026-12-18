# indian-movies-data

GitHub Actions pipeline that discovers Malayalam, Tamil & Hindi movies and
series via TMDB, joins IMDb ratings, and writes the result into a Turso
(libSQL) database. Feeds [NadanFlix](https://github.com/jerjose/NadanFlix),
a Stremio catalog addon — this repo has no addon-serving code itself, just
the data pipeline.

## What it does (`scripts/ingest.py`)

1. **Discover** — TMDB `/discover/{movie,tv}` for each of 6
   `(media_type, language)` combos (`ml`, `ta`, `hi` × movie, tv), paginated.
2. **Download IMDb ratings** — `title.ratings.tsv.gz` bulk file from
   `datasets.imdbws.com`. Runs concurrently with discovery (both are
   independent I/O, no reason to serialize them) on the same thread pool
   used for enrichment below.
3. **Enrich** — per-candidate TMDB `/movie|tv/{id}` + `external_ids` +
   `release_dates`/`content_ratings`, `CONCURRENT_BATCH_SIZE=8` parallel
   workers. Builds a `TitleRow` per candidate matched to an IMDb id (`tt...`,
   needed since Cinemeta/the addon's IDs are IMDb ids, not TMDB ids).
4. **Write to Turso** — atomic staging-table swap: build fully into
   `titles_staging` (the slow part), then `DROP TABLE titles` + `ALTER TABLE
   titles_staging RENAME TO titles` in one go. The addon's live queries see
   either the fully-old table or the fully-new one, never a half-replaced
   state mid-run.
5. **`votes_history`** — a separate table, never dropped/replaced like
   `titles` — accumulates one row per title per day (vote count snapshot).
   Used by the addon's Trending catalog to compute real vote velocity
   (growth over a window), which release-date age alone can't capture — an
   old title suddenly resurging in interest would otherwise be invisible.

## Schedule

GitHub Actions cron, `.github/workflows/update.yml`:

```
17 2 * * *   # 02:17 UTC daily (daily mode, Sunday sweep)
17 8 * * *   # backup
# Either scheduled run exits at once if a run already succeeded today
# (UTC); manual runs always go ahead.
```

Past IMDb's observed ~00:30 UTC dataset refresh, and off the top of the
hour, when GitHub's scheduler is most likely to delay or drop runs.

## Running manually

Via the Actions tab, or:

```bash
gh workflow run update.yml --repo jerjose/indian-movies-data -f mode=daily -f sweep=0
gh workflow run update.yml --repo jerjose/indian-movies-data -f mode=full
```

`daily` (~3k TMDB requests, ~3 min) updates in place; `full` (~27k requests,
~20 min) rebuilds the titles table.

## Secrets (GitHub Actions)

- `TMDB_KEY` — TMDB API key
- `TURSO_DATABASE_URL` / `TURSO_AUTH_TOKEN` — same database the addon reads
- `MDBLIST_KEY` — MDBList API key (optional; without it ratings aren't refreshed)

## Running locally

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

export TMDB_KEY="..."
export TURSO_DATABASE_URL="libsql://..."
export TURSO_AUTH_TOKEN="..."
export INGEST_MODE=daily   # or full

.venv/bin/python3 scripts/ingest.py
```

## Tests

```bash
.venv/bin/pip install pytest
.venv/bin/python3 -m pytest scripts/ -v
```

Covers the pure data-shaping functions (`is_ott_released_in_india`,
`extract_cast_names`, `extract_directors`, `extract_trailer_key`,
`build_row`). Does **not** cover `fetch_all_candidates` / `enrich` /
`fetch_imdb_ratings` / `main` — those need real network/Turso access and are
exercised by actually running the pipeline, not a unit test.
