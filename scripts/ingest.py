#!/usr/bin/env python3
"""Builds the Turso-hosted database the Stremio addon serves from: full
Malayalam/Tamil/Hindi movie+series superset, sourced from TMDB (discovery +
language + metadata truth) joined with IMDb's ratings file.

Why TMDB for language instead of IMDb's own bulk data: IMDb's akas.tsv.gz
`language` field only ever appears on *translated/alternate* title rows,
never on the isOriginalTitle=1 row (confirmed empirically: 0 of 13M+ such
rows have a non-null language) -- and region+language together label a
dubbed/regionally-displayed title, not the film's actual production
language (e.g. "Metropolis" shows up as region=IN, language=hi). IMDb's
free bulk dataset has no original-production-language field at all. TMDB's
`original_language` is real production metadata, so TMDB is the source of
truth here; IMDb is only used for its ratings.

This writes to a private Turso database the addon's own process queries --
nothing here is published as a standing dataset in this repo (no data file
is committed). That distinction matters: TMDB's API Terms of Use prohibit
"making derivatives of the TMDB APIs or TMDB Content" as a shared/published
artifact, but permit caching for up to 6 months for your own application's
use. Rebuilt daily, read only by the addon's own serving process --
ordinary caching for one application, not a derivative database shared
with anyone else. Running the fetch on GitHub Actions instead of locally
doesn't change that: what matters is where the *output* ends up (a private
DB only this app reads), not which machine did the computing.

No candidate cap -- this runs once a day as a GitHub Actions job, not live
per request, so it pulls everything TMDB has for each (type, language)
combination.
"""

import csv
import gzip
import io
import json
import os
import random
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import libsql

TMDB_KEY = os.environ.get("TMDB_KEY")
TURSO_DATABASE_URL = os.environ.get("TURSO_DATABASE_URL")
TURSO_AUTH_TOKEN = os.environ.get("TURSO_AUTH_TOKEN")
for name, val in (
    ("TMDB_KEY", TMDB_KEY),
    ("TURSO_DATABASE_URL", TURSO_DATABASE_URL),
    ("TURSO_AUTH_TOKEN", TURSO_AUTH_TOKEN),
):
    if not val:
        sys.exit(f"{name} env var not set")
# Optional: without it the external-ratings stage is skipped and the
# addon keeps serving whatever ratings the last keyed run stored.
MDBLIST_KEY = os.environ.get("MDBLIST_KEY")

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
LANGUAGES = ("ml", "ta", "hi")
MEDIA_TYPES = ("movie", "tv")
CONCURRENT_BATCH_SIZE = 8
# The scheduled GitHub Actions workflow always sets this explicitly (0 =
# no cap, full superset, for the daily cron; a workflow_dispatch input can
# override for a cheap test run). The "10" here is only a safety default
# for running this script locally without setting the env var at all.
CANDIDATE_CAP_PER_COMBO = int(os.environ.get("CANDIDATE_CAP_PER_COMBO", "10")) or None
IMDB_RATINGS_URL = "https://datasets.imdbws.com/title.ratings.tsv.gz"

# MDBList aggregates other sites' ratings by IMDb id. One batch request
# takes up to 200 ids and counts as a single request against the account's
# daily quota (1,000/day on the free plan, shared with anything else that
# uses the same account), so the full ~17k-title refresh costs ~86/day.
MDBLIST_URL = "https://api.mdblist.com/imdb/{kind}"
MDBLIST_BATCH_SIZE = 200
MDBLIST_KIND = {"movie": "movie", "series": "show"}
# MDBList source name -> external_ratings column. Stored as MDBList's
# normalized 0-100 `score`, not the per-source `value`: Letterboxd's value
# comes back out of 5 from the single-title endpoint but out of 10 from
# the batch endpoint, while score is consistent.
EXTERNAL_RATING_COLUMNS = {
    "tomatoes": "rt_score",
    "metacritic": "metacritic_score",
    "letterboxd": "letterboxd_score",
    "tmdb": "tmdb_score",
}
EXTERNAL_RATINGS_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS external_ratings (
    tconst TEXT PRIMARY KEY,
    {", ".join(f"{col} INTEGER" for col in EXTERNAL_RATING_COLUMNS.values())},
    updated_ordinal INTEGER
) WITHOUT ROWID
"""

SCHEMA = """
CREATE TABLE titles_staging (
    tconst TEXT PRIMARY KEY,
    title_type TEXT NOT NULL,
    language TEXT NOT NULL,
    name TEXT,
    original_name TEXT,
    release_date TEXT,
    runtime_minutes INTEGER,
    genres TEXT,
    is_adult INTEGER,
    overview TEXT,
    poster_path TEXT,
    backdrop_path TEXT,
    average_rating REAL,
    num_votes INTEGER,
    ott_released_in_india INTEGER,
    tmdb_rating REAL,
    tmdb_vote_count INTEGER,
    tagline TEXT,
    cast_names TEXT,        -- JSON array, top ~5 billed cast
    directors TEXT,         -- JSON array -- movie directors, or series creators
    trailer_key TEXT,       -- YouTube video key, nullable
    number_of_seasons INTEGER,   -- series only, NULL for movies
    number_of_episodes INTEGER   -- series only, NULL for movies
);
"""


def curl_get(url, binary=False, retries=15):
    last_err = None
    for attempt in range(retries):
        result = subprocess.run(
            ["curl", "-s", "-A", UA, url], capture_output=True, timeout=60, check=False
        )
        if result.returncode == 0:
            return result.stdout if binary else result.stdout.decode()
        last_err = subprocess.CalledProcessError(
            result.returncode, "curl", result.stdout, result.stderr
        )
        base = min(1.0 * (attempt + 1), 15.0)
        time.sleep(base + random.uniform(0, base * 0.5))
    raise last_err


def tmdb_get(path, params):
    params = dict(params, api_key=TMDB_KEY)
    url = f"https://api.themoviedb.org/3{path}?{urllib.parse.urlencode(params)}"
    return json.loads(curl_get(url))


def parse_mdblist_item(item):
    """One MDBList batch-response item -> (tconst, *scores) in
    EXTERNAL_RATING_COLUMNS order, or None if it has no IMDb id or none of
    the sources we keep. A missing source comes back with score null.
    """
    tconst = (item.get("ids") or {}).get("imdb")
    if not tconst:
        return None
    scores = {r.get("source"): r.get("score") for r in item.get("ratings") or []}
    values = [scores.get(source) for source in EXTERNAL_RATING_COLUMNS]
    if all(v is None for v in values):
        return None
    return (tconst, *values)


def mdblist_batch(kind, tconsts):
    url = (
        MDBLIST_URL.format(kind=kind)
        + "?"
        + urllib.parse.urlencode({"apikey": MDBLIST_KEY})
    )
    req = urllib.request.Request(
        url,
        data=json.dumps({"ids": tconsts}).encode(),
        headers={"Content-Type": "application/json", "User-Agent": UA},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


def fetch_external_ratings(rows):
    """Batch-fetch MDBList ratings for every row. Stops at the first failed
    request (quota exhausted, outage) and returns what it has -- the
    remaining titles keep their previously stored ratings. Errors print
    only the HTTP status, never the URL (it carries the API key).
    """
    results = []
    requests_made = 0
    for title_type, kind in MDBLIST_KIND.items():
        tconsts = [r.tconst for r in rows if r.title_type == title_type]
        for i in range(0, len(tconsts), MDBLIST_BATCH_SIZE):
            try:
                items = mdblist_batch(kind, tconsts[i : i + MDBLIST_BATCH_SIZE])
            except urllib.error.HTTPError as e:
                print(f"  MDBList HTTP {e.code}, stopping early", file=sys.stderr)
                return results, requests_made
            except (urllib.error.URLError, TimeoutError, ValueError) as e:
                print(f"  MDBList {type(e).__name__}, stopping early", file=sys.stderr)
                return results, requests_made
            requests_made += 1
            if not isinstance(items, list):
                print(
                    "  MDBList returned an error object, stopping early",
                    file=sys.stderr,
                )
                return results, requests_made
            results.extend(p for p in map(parse_mdblist_item, items) if p)
    return results, requests_made


def fetch_all_candidates(media_type, language):
    results = []
    page = 1
    while True:
        data = tmdb_get(
            f"/discover/{media_type}",
            {"with_original_language": language, "page": page, "include_adult": "true"},
        )
        batch = data.get("results", [])
        if not batch:
            break
        results.extend(batch)
        if CANDIDATE_CAP_PER_COMBO and len(results) >= CANDIDATE_CAP_PER_COMBO:
            return results[:CANDIDATE_CAP_PER_COMBO]
        total_pages = data.get("total_pages", page)
        if page >= total_pages:
            break
        page += 1
        time.sleep(0.2)
    return results


def enrich(args):
    tmdb_id, media_type, language = args
    # credits + videos cost nothing extra -- same single call via
    # append_to_response, just a longer comma list.
    append = "external_ids,credits,videos"
    if media_type == "movie":
        append += ",release_dates"
    try:
        data = tmdb_get(f"/{media_type}/{tmdb_id}", {"append_to_response": append})
        return data, media_type, language
    except Exception as e:
        print(f"  enrich error for {media_type}/{tmdb_id}: {e}", file=sys.stderr)
        return None, media_type, language


def is_ott_released_in_india(details, today):
    for country in (details.get("release_dates") or {}).get("results", []):
        if country.get("iso_3166_1") != "IN":
            continue
        for rd in country.get("release_dates", []):
            if (
                rd.get("type") in (4, 5)
                and (rd.get("release_date") or "9999")[:10] <= today
            ):
                return True
    return False


def fetch_imdb_ratings():
    # Decompressed and parsed directly from the downloaded bytes -- no
    # disk round-trip. There's no cross-run caching here (ratings are
    # re-fetched fresh every run by design), so writing to disk and
    # immediately reading it back in the same run was pure overhead.
    compressed = curl_get(IMDB_RATINGS_URL, binary=True)
    text = gzip.decompress(compressed).decode("utf-8")
    ratings = {}
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    for row in reader:
        ratings[row["tconst"]] = (float(row["averageRating"]), int(row["numVotes"]))
    return ratings


def extract_cast_names(details, limit=5):
    cast = (details.get("credits") or {}).get("cast") or []
    names = [c["name"] for c in cast[:limit] if c.get("name")]
    return json.dumps(names) if names else None


def extract_directors(details, media_type):
    if media_type == "movie":
        crew = (details.get("credits") or {}).get("crew") or []
        names = [
            c["name"] for c in crew if c.get("job") == "Director" and c.get("name")
        ]
    else:
        names = [c["name"] for c in details.get("created_by", []) if c.get("name")]
    return json.dumps(names) if names else None


def extract_trailer_key(details):
    videos = (details.get("videos") or {}).get("results") or []
    for v in videos:
        if v.get("site") == "YouTube" and v.get("type") == "Trailer":
            return v.get("key")
    return None


# Named fields instead of a plain tuple -- main() needs num_votes and
# tmdb_vote_count again later (for votes_history), and reaching back into
# a 23-element positional tuple by raw index (r[13], r[16]) would silently
# break if this tuple's field order ever changed. Same column order as
# SCHEMA/the INSERT statement below, but now with names to anchor it.
TitleRow = namedtuple(
    "TitleRow",
    [
        "tconst",
        "title_type",
        "language",
        "name",
        "original_name",
        "release_date",
        "runtime_minutes",
        "genres",
        "is_adult",
        "overview",
        "poster_path",
        "backdrop_path",
        "average_rating",
        "num_votes",
        "ott_released_in_india",
        "tmdb_rating",
        "tmdb_vote_count",
        "tagline",
        "cast_names",
        "directors",
        "trailer_key",
        "number_of_seasons",
        "number_of_episodes",
    ],
)


def build_row(details, media_type, language, ratings, today):
    imdb_id = (details.get("external_ids") or {}).get("imdb_id")
    if not imdb_id:
        return None
    rating = ratings.get(imdb_id)
    runtime = details.get("runtime")
    if runtime is None:
        episode_runtimes = details.get("episode_run_time") or []
        runtime = episode_runtimes[0] if episode_runtimes else None
    release_date = details.get("release_date") or details.get("first_air_date") or None
    return TitleRow(
        tconst=imdb_id,
        title_type="movie" if media_type == "movie" else "series",
        language=language,
        name=details.get("title") or details.get("name"),
        original_name=details.get("original_title") or details.get("original_name"),
        release_date=release_date,
        runtime_minutes=runtime,
        genres=json.dumps([g["name"] for g in details.get("genres", [])]),
        is_adult=int(bool(details.get("adult", False))),
        overview=details.get("overview") or None,
        poster_path=details.get("poster_path"),
        backdrop_path=details.get("backdrop_path"),
        average_rating=rating[0] if rating else None,
        num_votes=rating[1] if rating else None,
        ott_released_in_india=(
            int(is_ott_released_in_india(details, today))
            if media_type == "movie"
            else 0
        ),
        tmdb_rating=details.get("vote_average"),
        tmdb_vote_count=details.get("vote_count"),
        tagline=details.get("tagline") or None,
        cast_names=extract_cast_names(details),
        directors=extract_directors(details, media_type),
        trailer_key=extract_trailer_key(details),
        number_of_seasons=details.get("number_of_seasons")
        if media_type != "movie"
        else None,
        number_of_episodes=details.get("number_of_episodes")
        if media_type != "movie"
        else None,
    )


def main():
    # Per-stage wall-clock timing, printed as a summary at the end -- lets
    # a slow run be diagnosed from its own output instead of guessing
    # which stage ate the time (how the votes_history stall above went
    # unnoticed for so long: no stage was ever timed).
    stage_times = {}
    run_start = time.monotonic()

    candidates = []
    seen = set()

    # The IMDb ratings download (one big file fetch) and the 6 TMDB
    # discovery combos below are all fully independent of each other --
    # running them one after another just serializes I/O-bound waits
    # that could overlap. Same pool as the enrich() step further down.
    stage_start = time.monotonic()
    with ThreadPoolExecutor(max_workers=CONCURRENT_BATCH_SIZE) as pool:
        ratings_future = pool.submit(fetch_imdb_ratings)

        print("Discovering candidates...", file=sys.stderr)
        combos = [(mt, lang) for mt in MEDIA_TYPES for lang in LANGUAGES]

        def _timed_fetch(combo):
            t0 = time.monotonic()
            results = fetch_all_candidates(*combo)
            return results, time.monotonic() - t0

        discover_results = pool.map(_timed_fetch, combos)
        for (media_type, language), (results, elapsed) in zip(combos, discover_results):
            print(
                f"  {media_type}/{language}: found {len(results)} ({elapsed:.1f}s)",
                file=sys.stderr,
            )
            for r in results:
                key = (r["id"], media_type, language)
                if key not in seen:
                    seen.add(key)
                    candidates.append(key)

        print(f"Total unique candidates: {len(candidates)}", file=sys.stderr)

        ratings = ratings_future.result()
        print(f"  loaded {len(ratings)} rated titles from IMDb", file=sys.stderr)
    stage_times["discovery + ratings download (overlapped)"] = (
        time.monotonic() - stage_start
    )

    # Computed once, not per movie candidate inside is_ott_released_in_india
    # -- it's the same value (today's date) for the whole run.
    today = time.strftime("%Y-%m-%d")

    stage_start = time.monotonic()
    print("Enriching (details + external_ids + release_dates)...", file=sys.stderr)
    rows = []
    with ThreadPoolExecutor(max_workers=CONCURRENT_BATCH_SIZE) as pool:
        for i, (details, media_type, language) in enumerate(
            pool.map(enrich, candidates)
        ):
            if details is not None:
                row = build_row(details, media_type, language, ratings, today)
                if row:
                    rows.append(row)
            if (i + 1) % 500 == 0:
                elapsed = time.monotonic() - stage_start
                rate = (i + 1) / elapsed if elapsed > 0 else 0
                print(
                    f"  enriched {i + 1}/{len(candidates)} ({rate:.1f}/s)",
                    file=sys.stderr,
                )
    stage_times["enrichment"] = time.monotonic() - stage_start

    print(f"Final rows (matched to an IMDb id): {len(rows)}", file=sys.stderr)

    # The discovery dedup above keys on (tmdb_id, media_type, language), but
    # tconst (IMDb id) is the table's primary key -- two different TMDB
    # entries (e.g. a title mis-tagged under two language combos, or a
    # duplicate TMDB listing for the same film) can still resolve to the
    # same tconst via external_ids, which executemany below would reject
    # with a UNIQUE constraint violation. Dedup by tconst here, keeping the
    # first occurrence.
    seen_tconst = set()
    deduped_rows = []
    for row in rows:
        if row.tconst not in seen_tconst:
            seen_tconst.add(row.tconst)
            deduped_rows.append(row)
    if len(deduped_rows) != len(rows):
        print(
            f"  dropped {len(rows) - len(deduped_rows)} duplicate tconst rows",
            file=sys.stderr,
        )
    rows = deduped_rows

    # Fetched before opening the Turso connection, not alongside the
    # external_ratings write below: the fetch takes minutes, and Turso
    # drops a connection left idle that long ("stream not found"), which
    # failed the whole run at the final commit.
    external = []
    if MDBLIST_KEY:
        stage_start = time.monotonic()
        print("Fetching external ratings (MDBList)...", file=sys.stderr)
        external, requests_made = fetch_external_ratings(rows)
        print(
            f"  {len(external)} titles rated, {requests_made} requests",
            file=sys.stderr,
        )
        stage_times["external ratings fetch"] = time.monotonic() - stage_start
    else:
        print("MDBLIST_KEY not set, skipping external ratings", file=sys.stderr)

    stage_start = time.monotonic()
    print("Writing to Turso...", file=sys.stderr)
    con = libsql.connect(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN)
    con.execute("DROP TABLE IF EXISTS titles_staging")
    con.execute(SCHEMA)
    # executemany sends one network round-trip per row over Turso's remote
    # Hrana protocol -- measured at ~67ms/row, which is what actually made
    # the full ~20k-row write take 2+ hours (not a hang). A single
    # multi-row INSERT per chunk is one round-trip regardless of row
    # count: the same measurement showed ~1ms/row, a ~65x difference.
    placeholders = "(" + ",".join(["?"] * len(TitleRow._fields)) + ")"
    chunk_size = 1000
    for i in range(0, len(rows), chunk_size):
        chunk = rows[i : i + chunk_size]
        sql = (
            f"INSERT INTO titles_staging VALUES {','.join([placeholders] * len(chunk))}"
        )
        params = [v for row in chunk for v in row]
        con.execute(sql, params)
        print(f"  wrote {min(i + chunk_size, len(rows))}/{len(rows)}", file=sys.stderr)
    # Atomic swap: build fully into the staging table above (the slow
    # part), then drop the old live table and rename staging over it in
    # one go -- the addon's live queries see either the fully-old table
    # or the fully-new one, never a half-replaced state.
    con.execute("DROP TABLE IF EXISTS titles")
    con.execute("ALTER TABLE titles_staging RENAME TO titles")
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_titles_query ON titles(title_type, language, release_date)"
    )
    stage_times["titles write (staging + swap + index)"] = (
        time.monotonic() - stage_start
    )

    stage_start = time.monotonic()
    # votes_history accumulates across days (never dropped/replaced like
    # titles) -- the addon's Trending catalog needs it to compute real
    # vote velocity (today's count vs ~7 days ago), which release-date age
    # alone can't capture: an old film suddenly resurging in interest
    # would otherwise be invisible to a release-date-based "trending".
    #
    # snapshot_date is stored as an INTEGER day-ordinal (Python's
    # date.toordinal(), a plain monotonic day count) rather than an ISO
    # text string -- smaller per-row storage and faster range comparisons
    # than comparing date strings. WITHOUT ROWID: this table is a pure
    # composite-key lookup with no need for SQLite's implicit rowid, so
    # skipping it stores rows directly in the primary-key b-tree instead
    # of a separate rowid index -- more compact at the row counts this
    # grows to (titles x retention days).
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS votes_history (
            tconst TEXT,
            snapshot_date INTEGER,
            num_votes INTEGER,
            tmdb_vote_count INTEGER,
            PRIMARY KEY (tconst, snapshot_date)
        ) WITHOUT ROWID
        """
    )
    # Retention cleanup scans by snapshot_date, not tconst (the primary
    # key's leading column) -- a secondary index keeps that a range scan
    # instead of a full table scan as this grows to ~titles x 30 days.
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_votes_history_date ON votes_history(snapshot_date)"
    )

    today_ordinal = date.today().toordinal()
    # Keep a title's snapshot if it has *either* an IMDb or a TMDB vote
    # count -- a title missing one shouldn't be dropped from history
    # entirely just because the other source hasn't caught up yet.
    history_rows = [
        (r.tconst, today_ordinal, r.num_votes, r.tmdb_vote_count)
        for r in rows
        if r.num_votes is not None or r.tmdb_vote_count is not None
    ]
    # Same executemany pitfall as the titles write above: one network
    # round-trip per row over Turso's remote Hrana protocol. A single
    # multi-row INSERT per chunk avoids it.
    history_placeholders = "(?, ?, ?, ?)"
    print("Writing votes_history...", file=sys.stderr)
    for i in range(0, len(history_rows), chunk_size):
        chunk = history_rows[i : i + chunk_size]
        sql = (
            "INSERT OR REPLACE INTO votes_history VALUES "
            f"{','.join([history_placeholders] * len(chunk))}"
        )
        params = [v for row in chunk for v in row]
        con.execute(sql, params)
        print(
            f"  wrote {min(i + chunk_size, len(history_rows))}/{len(history_rows)}",
            file=sys.stderr,
        )
    # Retention: 30 days of history, plus a small buffer so a missed/late
    # run doesn't leave a gap with nothing to compare against for the
    # addon's 7-day trending lookback.
    retention_cutoff = today_ordinal - 33
    con.execute("DELETE FROM votes_history WHERE snapshot_date < ?", [retention_cutoff])
    stage_times["votes_history write + retention"] = time.monotonic() - stage_start

    stage_start = time.monotonic()
    # external_ratings persists across runs (upserted, never dropped like
    # titles), so a skipped or partial MDBList fetch leaves the previous
    # ratings in place. Created even without a key: the addon LEFT JOINs
    # it, and the join needs the table to exist.
    con.execute(EXTERNAL_RATINGS_SCHEMA)
    ext_placeholders = "(" + ",".join(["?"] * (len(EXTERNAL_RATING_COLUMNS) + 2)) + ")"
    for i in range(0, len(external), chunk_size):
        chunk = external[i : i + chunk_size]
        sql = (
            "INSERT OR REPLACE INTO external_ratings VALUES "
            f"{','.join([ext_placeholders] * len(chunk))}"
        )
        con.execute(sql, [v for row in chunk for v in (*row, today_ordinal)])

    con.commit()
    con.close()
    stage_times["external ratings write + commit"] = time.monotonic() - stage_start

    print("\nTiming summary:", file=sys.stderr)
    for label, elapsed in stage_times.items():
        print(f"  {label}: {elapsed:.1f}s", file=sys.stderr)
    print(f"  TOTAL: {time.monotonic() - run_start:.1f}s", file=sys.stderr)

    print("Done.")


if __name__ == "__main__":
    main()
