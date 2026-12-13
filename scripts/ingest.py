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

Two modes (INGEST_MODE). "full" discovers and enriches everything
(~27k TMDB requests) and rebuilds the titles table atomically -- the
first run, or recovery. "daily" (the scheduled run) updates in place for
~3k requests: IMDb ratings for every title from the one ratings file,
new and recent releases (RECENT_WINDOW_DAYS), the DAILY_REFRESH titles
refreshed longest ago (a full cycle every ~10 days), and on Sundays a
complete discovery sweep that adds old titles newly on TMDB and checks
titles discovery no longer returns.
"""

import csv
import gzip
import io
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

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

# Run modes. "full" rebuilds the titles table from a complete discovery +
# enrichment pass (first run, or recovery). "daily" updates in place:
# IMDb ratings for every title, new and recent releases, the
# DAILY_REFRESH titles refreshed longest ago, and -- on sweep days -- a
# complete discovery pass to find old titles newly added to TMDB and
# titles that have disappeared from it.
INGEST_MODE = os.environ.get("INGEST_MODE", "daily")
# "auto" sweeps on SWEEP_WEEKDAY; "1" / "0" force it on / off.
SWEEP = os.environ.get("SWEEP", "auto")
SWEEP_WEEKDAY = 6  # Sunday (date.weekday(): Monday = 0)
RECENT_WINDOW_DAYS = int(os.environ.get("RECENT_WINDOW_DAYS", "90"))
DAILY_REFRESH = int(os.environ.get("DAILY_REFRESH", "2500"))
# TMDB titles with no IMDb id can't become rows (tconst is the key), so
# without a memory of them every sweep would re-fetch all ~4,700 as "new".
# Each is re-checked this many days after its last check, plus a spread
# by tmdb_id so they don't all come due on the same sweep.
UNMATCHED_RECHECK_DAYS = 30
UNMATCHED_RECHECK_SPREAD = 28
UNMATCHED_SCHEMA = """
CREATE TABLE IF NOT EXISTS unmatched_titles (
    tmdb_id INTEGER,
    media_type TEXT,
    language TEXT,
    checked INTEGER,   -- date.toordinal() of the last details fetch
    PRIMARY KEY (tmdb_id, media_type, language)
) WITHOUT ROWID
"""

# Set by the workflow's backup schedule: exit at once if a run already
# succeeded today, so the backup only does work when the main run was
# dropped or failed.
SKIP_IF_DONE_TODAY = os.environ.get("SKIP_IF_DONE_TODAY") == "1"
RUNS_SCHEMA = """
CREATE TABLE IF NOT EXISTS ingest_runs (
    run_date INTEGER PRIMARY KEY,  -- date.toordinal() of a successful run
    mode TEXT,
    finished_at TEXT
)
"""

# TMDB's status_code for "The resource you requested could not be found."
TMDB_NOT_FOUND = 34
# TMDB's /discover stops at page 500 (20 results/page). A query matching
# more than this is split into date ranges until each half fits -- Hindi
# movies hit this cap and silently lost everything past 10,000.
DISCOVER_RESULT_CAP = 10000
DISCOVER_DATE_PARAM = {"movie": "primary_release_date", "tv": "first_air_date"}
DISCOVER_DATE_MIN = date(1870, 1, 1)
TITLE_TYPE = {"movie": "movie", "tv": "series"}
MEDIA_TYPE = {v: k for k, v in TITLE_TYPE.items()}

# Request counters for the run summary (enrich runs in threads).
REQUEST_COUNTS = {"tmdb": 0, "mdblist": 0}
_request_counts_lock = threading.Lock()


def count_request(service):
    with _request_counts_lock:
        REQUEST_COUNTS[service] += 1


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
    ott_released_in_india INTEGER,  -- any country's TMDB digital/physical date
                                    -- has passed (name predates that; the addon
                                    -- reads this column)
    tmdb_rating REAL,
    tmdb_vote_count INTEGER,
    tagline TEXT,
    cast_names TEXT,        -- JSON array, top ~5 billed cast
    directors TEXT,         -- JSON array -- movie directors, or series creators
    trailer_key TEXT,       -- YouTube video key, nullable
    number_of_seasons INTEGER,   -- series only, NULL for movies
    number_of_episodes INTEGER,  -- series only, NULL for movies
    tmdb_id INTEGER,             -- for re-fetching details by id
    last_enriched INTEGER,       -- date.toordinal() of the last details fetch
    digital_anywhere INTEGER,    -- JustWatch lists it in any country (sticky)
    digital_first_seen INTEGER,  -- date.toordinal() of the check where
                                 -- digital_anywhere went 0 -> 1; NULL if it was
                                 -- already digital when first checked
    digital_release_date TEXT    -- earliest TMDB digital/physical release date,
                                 -- any country (movies; may be in the future)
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
    count_request("tmdb")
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
    count_request("mdblist")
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


def discover_page(media_type, language, page, gte=None, lte=None):
    params = {
        "with_original_language": language,
        "page": page,
        "include_adult": "true",
    }
    date_param = DISCOVER_DATE_PARAM[media_type]
    if gte:
        params[f"{date_param}.gte"] = gte.isoformat()
    if lte:
        params[f"{date_param}.lte"] = lte.isoformat()
    return tmdb_get(f"/discover/{media_type}", params)


def split_date_range(gte, lte):
    """Two halves of [gte, lte], or None if it can't be split further."""
    if (lte - gte).days < 1:
        return None
    mid = gte + (lte - gte) // 2
    return (gte, mid), (mid + timedelta(days=1), lte)


RESULT_DATE_FIELD = {"movie": "release_date", "tv": "first_air_date"}


def page_through(media_type, language, first, gte=None, lte=None):
    """All results of a query whose page 1 is already fetched, up to
    TMDB's 500-page limit."""
    results = list(first.get("results", []))
    total_pages = min(first.get("total_pages", 1), DISCOVER_RESULT_CAP // 20)
    for page in range(2, total_pages + 1):
        if CANDIDATE_CAP_PER_COMBO and len(results) >= CANDIDATE_CAP_PER_COMBO:
            break
        results.extend(
            discover_page(media_type, language, page, gte, lte).get("results", [])
        )
        time.sleep(0.2)
    if CANDIDATE_CAP_PER_COMBO:
        results = results[:CANDIDATE_CAP_PER_COMBO]
    return results


def discover(media_type, language, gte=None, lte=None):
    """Every TMDB result for one (type, language), optionally within a
    release-date range. A query matching more than DISCOVER_RESULT_CAP is
    split into date halves, recursively, since TMDB serves at most 500
    pages.

    Date filters exclude undated titles, so when a whole combo has to be
    split, its unsplit query (the 10,000 most popular) is also paged
    through and its undated results kept -- that reaches every undated
    title except any ranked below the cap.
    """
    first = discover_page(media_type, language, 1, gte, lte)
    total = first.get("total_results", 0)
    if total > DISCOVER_RESULT_CAP:
        halves = split_date_range(
            gte or DISCOVER_DATE_MIN, lte or date.today() + timedelta(days=3650)
        )
        if halves:
            dated = [
                r for half in halves for r in discover(media_type, language, *half)
            ]
            if gte is None and lte is None:
                date_field = RESULT_DATE_FIELD[media_type]
                undated = [
                    r
                    for r in page_through(media_type, language, first)
                    if not r.get(date_field)
                ]
                print(
                    f"  {media_type}/{language}: {total} results > cap, split by "
                    f"date ({len(dated)} dated) + {len(undated)} undated from the "
                    "top results",
                    file=sys.stderr,
                )
                return dated + undated
            return dated
    return page_through(media_type, language, first, gte, lte)


def discover_keys(gte=None, lte=None):
    """(tmdb_id, media_type, language) for every combo, deduplicated."""
    combos = [(mt, lang) for mt in MEDIA_TYPES for lang in LANGUAGES]
    keys = set()
    with ThreadPoolExecutor(max_workers=CONCURRENT_BATCH_SIZE) as pool:
        for (mt, lang), results in zip(
            combos, pool.map(lambda c: discover(*c, gte, lte), combos)
        ):
            print(f"  {mt}/{lang}: found {len(results)}", file=sys.stderr)
            keys.update((r["id"], mt, lang) for r in results)
    return keys


def enrich(args):
    tmdb_id, media_type, language = args
    # credits + videos cost nothing extra -- same single call via
    # append_to_response, just a longer comma list.
    append = "external_ids,credits,videos,watch/providers"
    if media_type == "movie":
        append += ",release_dates"
    try:
        data = tmdb_get(f"/{media_type}/{tmdb_id}", {"append_to_response": append})
        return data, media_type, language
    except Exception as e:
        print(f"  enrich error for {media_type}/{tmdb_id}: {e}", file=sys.stderr)
        return None, media_type, language


def has_digital_release_date(details, today):
    """True if any country's TMDB release dates include a digital (4) or
    physical (5) release on or before today. Any country, not just India:
    a digital release anywhere means HD copies exist.
    """
    for country in (details.get("release_dates") or {}).get("results", []):
        for rd in country.get("release_dates", []):
            if (
                rd.get("type") in (4, 5)
                and (rd.get("release_date") or "9999")[:10] <= today
            ):
                return True
    return False


def earliest_digital_release_date(details):
    """Earliest TMDB digital (4) or physical (5) release date in any
    country, as YYYY-MM-DD, or None. May be in the future (announced)."""
    dates = [
        rd["release_date"][:10]
        for country in (details.get("release_dates") or {}).get("results", [])
        for rd in country.get("release_dates", [])
        if rd.get("type") in (4, 5) and rd.get("release_date")
    ]
    return min(dates) if dates else None


WATCH_MONETIZATION_TYPES = ("flatrate", "free", "ads", "rent", "buy")


def has_watch_providers(details):
    """True if JustWatch (via TMDB's watch/providers) lists the title on
    any platform in any country, rent and buy included.
    """
    countries = (details.get("watch/providers") or {}).get("results") or {}
    return any(
        country.get(kind)
        for country in countries.values()
        for kind in WATCH_MONETIZATION_TYPES
    )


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
        "tmdb_id",
        "last_enriched",
        "digital_anywhere",
        "digital_first_seen",
        "digital_release_date",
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
            int(has_digital_release_date(details, today))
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
        tmdb_id=details.get("id"),
        last_enriched=date.fromisoformat(today).toordinal(),
        digital_anywhere=int(has_watch_providers(details)),
        # Set only by the upsert, on a 0 -> 1 change between two checks (see
        # STICKY_UPDATES): a title already digital when first seen gives no
        # date for when that happened.
        digital_first_seen=None,
        digital_release_date=earliest_digital_release_date(details)
        if media_type == "movie"
        else None,
    )


# One title as the daily run sees it in the database.
DbTitle = namedtuple(
    "DbTitle",
    ["tconst", "tmdb_id", "media_type", "language", "last_enriched"],
)


def db_key(t):
    return (t.tmdb_id, t.media_type, t.language)


def pick_stalest(titles, exclude_keys, n):
    """The n titles refreshed longest ago, skipping ones already being
    fetched this run. Never-refreshed (NULL) sorts first; ties by tconst
    so the order is stable across runs.
    """
    candidates = [t for t in titles if db_key(t) not in exclude_keys]
    candidates.sort(key=lambda t: (t.last_enriched or 0, t.tconst))
    return candidates[:n]


def sweep_unseen(titles, seen_keys):
    """Keys of titles the sweep's discovery didn't return. Not deleted on
    that alone: discovery can't reach some titles that still exist (e.g.
    undated ones in a combo that had to be split by date). They're
    fetched directly instead, and deleted only if TMDB says they're gone
    or their language changed.
    """
    return {db_key(t) for t in titles if db_key(t) not in seen_keys}


CHUNK_SIZE = 1000


def connect():
    return libsql.connect(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN)


def chunked_insert(con, sql_prefix, rows, width, suffix=""):
    """One multi-row INSERT per CHUNK_SIZE rows. executemany sends one
    network round-trip per row over Turso's remote Hrana protocol
    (measured ~67ms/row, which made a full write take 2+ hours); a
    multi-row INSERT is one round-trip per chunk (~1ms/row).
    """
    placeholders = "(" + ",".join(["?"] * width) + ")"
    for i in range(0, len(rows), CHUNK_SIZE):
        chunk = rows[i : i + CHUNK_SIZE]
        sql = f"{sql_prefix} VALUES {','.join([placeholders] * len(chunk))} {suffix}"
        con.execute(sql, [v for row in chunk for v in row])


def chunked_in(con, sql_template, values, size=500):
    """Run sql_template (containing one "{in}" placeholder list) over
    values in chunks, to stay well under SQLite's bound-parameter limit.
    """
    for i in range(0, len(values), size):
        chunk = values[i : i + size]
        con.execute(sql_template.format(in_=",".join(["?"] * len(chunk))), chunk)


def already_ran_today(today_ordinal):
    con = connect()
    try:
        con.execute(RUNS_SCHEMA)
        row = con.execute(
            "SELECT 1 FROM ingest_runs WHERE run_date = ?", [today_ordinal]
        ).fetchone()
    finally:
        con.close()
    return row is not None


def unmatched_due(tmdb_id, checked, today_ordinal):
    """Whether a title with no IMDb id is due for another look."""
    interval = UNMATCHED_RECHECK_DAYS + tmdb_id % UNMATCHED_RECHECK_SPREAD
    return today_ordinal - checked >= interval


def read_db_state(today_ordinal):
    """(titles we have, keys of no-IMDb-id titles not yet due a recheck)."""
    con = connect()
    try:
        columns = {r[1] for r in con.execute("PRAGMA table_info(titles)").fetchall()}
        if "tmdb_id" not in columns:
            sys.exit("titles has no tmdb_id column -- run once with INGEST_MODE=full")
        rows = con.execute(
            "SELECT tconst, tmdb_id, title_type, language, last_enriched FROM titles"
        ).fetchall()
        con.execute(UNMATCHED_SCHEMA)
        unmatched = con.execute(
            "SELECT tmdb_id, media_type, language, checked FROM unmatched_titles"
        ).fetchall()
    finally:
        con.close()
    titles = [
        DbTitle(tconst, tmdb_id, MEDIA_TYPE[title_type], lang, last)
        for tconst, tmdb_id, title_type, lang, last in rows
    ]
    not_due = {
        (tmdb_id, mt, lang)
        for tmdb_id, mt, lang, checked in unmatched
        if not unmatched_due(tmdb_id, checked, today_ordinal)
    }
    return titles, not_due


def enrich_all(keys, ratings, today_str, stage_times):
    """Details for every key -> (rows, keys to remove, keys with no IMDb
    id). A key is removed when TMDB reports the title gone (status_code
    34, "resource not found") or its original_language no longer matches
    the language we filed it under. Any other failure keeps the title as
    it is.
    """
    stage_start = time.monotonic()
    keys = sorted(keys)
    print(f"Enriching {len(keys)} titles...", file=sys.stderr)
    rows, gone, unmatched, failed = [], [], [], 0
    with ThreadPoolExecutor(max_workers=CONCURRENT_BATCH_SIZE) as pool:
        for i, (key, (details, media_type, language)) in enumerate(
            zip(keys, pool.map(enrich, keys))
        ):
            if details is None:
                failed += 1
            elif details.get("status_code") == TMDB_NOT_FOUND:
                gone.append(key)
            elif details.get("original_language") not in (None, language):
                gone.append(key)
            else:
                row = build_row(details, media_type, language, ratings, today_str)
                if row:
                    rows.append(row)
                else:
                    unmatched.append(key)
            if (i + 1) % 500 == 0:
                elapsed = time.monotonic() - stage_start
                print(
                    f"  enriched {i + 1}/{len(keys)} ({(i + 1) / elapsed:.1f}/s)",
                    file=sys.stderr,
                )
    # Two TMDB entries can resolve to the same IMDb id; tconst is the
    # primary key, so keep the first.
    seen, deduped = set(), []
    for row in rows:
        if row.tconst not in seen:
            seen.add(row.tconst)
            deduped.append(row)
    print(
        f"  {len(deduped)} rows, {len(rows) - len(deduped)} duplicate tconsts dropped, "
        f"{failed} failed, {len(gone)} gone or language changed",
        file=sys.stderr,
    )
    stage_times["enrichment"] = time.monotonic() - stage_start
    return deduped, gone, unmatched


def table_columns(con, table):
    return {r[1] for r in con.execute(f"PRAGMA table_info({table})").fetchall()}


def schema_column_types():
    """{column: type} parsed from SCHEMA, for adding new columns in place."""
    types = {}
    for line in SCHEMA.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2 and parts[0] in TitleRow._fields:
            types[parts[0]] = parts[1].rstrip(",")
    return types


def add_missing_columns(con):
    """Bring an existing titles table up to SCHEMA by adding any columns
    it lacks, so a daily run works after new fields are introduced
    without needing a full rebuild first.
    """
    existing = table_columns(con, "titles")
    for column, col_type in schema_column_types().items():
        if column not in existing:
            con.execute(f"ALTER TABLE titles ADD COLUMN {column} {col_type}")
    if "digital_release_date" not in existing:
        # One-time, alongside that column: digital_first_seen used to be set
        # on a title's first check, so every title already digital got the
        # day tracking started. Only 0 -> 1 changes count now; clear those.
        con.execute("UPDATE titles SET digital_first_seen = NULL")


# Columns an upsert must not simply overwrite: being digital is sticky (a
# film doesn't become un-released, and a bad provider-data day shouldn't
# hide anything); the first-seen date is set once, on the check where a
# title previously seen as not digital shows up digital. (SET expressions
# read the row's values from before this update.)
STICKY_UPDATES = {
    "digital_anywhere": "MAX(COALESCE(titles.digital_anywhere, 0), "
    "excluded.digital_anywhere)",
    "digital_first_seen": "COALESCE(titles.digital_first_seen, "
    "CASE WHEN titles.digital_anywhere = 0 AND excluded.digital_anywhere = 1 "
    "THEN excluded.last_enriched END)",
}


def write_full(con, rows):
    """Atomic rebuild: fill a staging table, then drop the live table and
    rename staging over it -- the addon sees either the whole old table
    or the whole new one, never a half-written state. Sticky digital
    fields are carried over from the old table first.
    """
    con.execute("DROP TABLE IF EXISTS titles_staging")
    con.execute(SCHEMA)
    chunked_insert(con, "INSERT INTO titles_staging", rows, len(TitleRow._fields))
    if table_columns(con, "titles"):
        add_missing_columns(con)  # so the carry-over below sees migrated values
    if {"digital_anywhere", "digital_first_seen"} <= table_columns(con, "titles"):
        con.execute(
            """
            UPDATE titles_staging SET
                digital_anywhere = MAX(digital_anywhere, COALESCE(
                    (SELECT t.digital_anywhere FROM titles t
                     WHERE t.tconst = titles_staging.tconst), 0)),
                digital_first_seen = COALESCE(
                    (SELECT t.digital_first_seen FROM titles t
                     WHERE t.tconst = titles_staging.tconst),
                    CASE WHEN digital_anywhere = 1 AND (
                        SELECT t.digital_anywhere FROM titles t
                        WHERE t.tconst = titles_staging.tconst) = 0
                    THEN last_enriched END)
            """
        )
    con.execute("DROP TABLE IF EXISTS titles")
    con.execute("ALTER TABLE titles_staging RENAME TO titles")
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_titles_query "
        "ON titles(title_type, language, release_date)"
    )


def write_daily(con, rows, delete_tconsts, ratings, db_tconsts):
    add_missing_columns(con)
    cols = TitleRow._fields
    update_set = ", ".join(
        f"{c} = {STICKY_UPDATES.get(c, f'excluded.{c}')}" for c in cols if c != "tconst"
    )
    chunked_insert(
        con,
        f"INSERT INTO titles ({', '.join(cols)})",
        rows,
        len(cols),
        suffix=f"ON CONFLICT(tconst) DO UPDATE SET {update_set}",
    )
    chunked_in(con, "DELETE FROM titles WHERE tconst IN ({in_})", delete_tconsts)
    chunked_in(
        con, "DELETE FROM external_ratings WHERE tconst IN ({in_})", delete_tconsts
    )

    # IMDb rating/votes for every title, from today's ratings file -- the
    # one thing refreshed daily for the whole catalog (1 download).
    refreshed = {row.tconst for row in rows}
    fresh = [
        (t, *ratings[t]) for t in db_tconsts if t in ratings and t not in refreshed
    ]
    con.execute("DROP TABLE IF EXISTS imdb_ratings_stage")
    con.execute(
        "CREATE TABLE imdb_ratings_stage "
        "(tconst TEXT PRIMARY KEY, average_rating REAL, num_votes INTEGER)"
    )
    chunked_insert(con, "INSERT INTO imdb_ratings_stage", fresh, 3)
    con.execute(
        """
        UPDATE titles SET
            average_rating = (SELECT s.average_rating FROM imdb_ratings_stage s
                              WHERE s.tconst = titles.tconst),
            num_votes = (SELECT s.num_votes FROM imdb_ratings_stage s
                         WHERE s.tconst = titles.tconst)
        WHERE tconst IN (SELECT tconst FROM imdb_ratings_stage)
        """
    )
    con.execute("DROP TABLE imdb_ratings_stage")


def write_history_and_ratings(con, external, today_ordinal):
    # votes_history accumulates across days for the addon's Trending
    # catalog (vote velocity). One snapshot per title per day, taken from
    # titles after today's updates; ~33 days kept.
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
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_votes_history_date "
        "ON votes_history(snapshot_date)"
    )
    con.execute(
        "INSERT OR REPLACE INTO votes_history "
        "SELECT tconst, ?, num_votes, tmdb_vote_count FROM titles "
        "WHERE num_votes IS NOT NULL OR tmdb_vote_count IS NOT NULL",
        [today_ordinal],
    )
    con.execute(
        "DELETE FROM votes_history WHERE snapshot_date < ?", [today_ordinal - 33]
    )

    # external_ratings persists across runs (upserted), so a skipped or
    # partial MDBList fetch keeps the previous ratings. Created even
    # without a key: the addon LEFT JOINs it.
    con.execute(EXTERNAL_RATINGS_SCHEMA)
    chunked_insert(
        con,
        "INSERT OR REPLACE INTO external_ratings",
        [(*row, today_ordinal) for row in external],
        len(EXTERNAL_RATING_COLUMNS) + 2,
    )


def main():
    if INGEST_MODE not in ("full", "daily"):
        sys.exit(f"INGEST_MODE must be full or daily, not {INGEST_MODE!r}")
    stage_times = {}
    run_start = time.monotonic()
    today = date.today()
    today_str = today.isoformat()
    sweep = INGEST_MODE == "daily" and (
        SWEEP == "1" or (SWEEP == "auto" and today.weekday() == SWEEP_WEEKDAY)
    )
    print(f"mode={INGEST_MODE} sweep={sweep} date={today_str}", file=sys.stderr)
    if SKIP_IF_DONE_TODAY and already_ran_today(today.toordinal()):
        print(
            "A run already succeeded today -- backup run not needed.", file=sys.stderr
        )
        return

    # -- read phase (daily): what we already have --------------------------
    db_titles, unmatched_not_due = (
        read_db_state(today.toordinal()) if INGEST_MODE == "daily" else ([], set())
    )
    known = {db_key(t): t for t in db_titles}

    # -- fetch phase: TMDB discovery + IMDb ratings, no DB connection open --
    stage_start = time.monotonic()
    with ThreadPoolExecutor(max_workers=1) as pool:
        ratings_future = pool.submit(fetch_imdb_ratings)
        if INGEST_MODE == "full":
            print("Discovering all titles...", file=sys.stderr)
            to_enrich = discover_keys()
            recent = new = unseen = set()
            stalest = []
        else:
            print(
                f"Discovering releases from the last {RECENT_WINDOW_DAYS} days...",
                file=sys.stderr,
            )
            recent = discover_keys(today - timedelta(days=RECENT_WINDOW_DAYS), today)
            swept = set()
            if sweep:
                print("Sweep: discovering all titles...", file=sys.stderr)
                swept = discover_keys()
            # Recent releases are always looked at (a new title usually gets
            # its IMDb link within days); older no-IMDb-id titles only
            # when due a recheck.
            new = (recent - known.keys()) | (
                swept - known.keys() - recent - unmatched_not_due
            )
            unseen = sweep_unseen(db_titles, swept | recent) if sweep else set()
            stalest = pick_stalest(db_titles, recent | new | unseen, DAILY_REFRESH)
            to_enrich = recent | new | unseen | {db_key(t) for t in stalest}
        ratings = ratings_future.result()
    print(f"  {len(ratings)} IMDb ratings loaded", file=sys.stderr)
    stage_times["discovery + IMDb ratings"] = time.monotonic() - stage_start

    rows, gone, unmatched = enrich_all(to_enrich, ratings, today_str, stage_times)
    delete_tconsts = [known[k].tconst for k in gone if k in known]

    # MDBList for every title the table will hold after this run.
    deleted = set(delete_tconsts)
    rated_titles = {row.tconst: row.title_type for row in rows}
    for t in db_titles:
        if t.tconst not in deleted:
            rated_titles.setdefault(t.tconst, TITLE_TYPE[t.media_type])
    external = []
    if MDBLIST_KEY:
        stage_start = time.monotonic()
        print("Fetching external ratings (MDBList)...", file=sys.stderr)
        RatedTitle = namedtuple("RatedTitle", ["tconst", "title_type"])
        external, _ = fetch_external_ratings(
            [RatedTitle(t, tt) for t, tt in rated_titles.items()]
        )
        print(f"  {len(external)} titles rated", file=sys.stderr)
        stage_times["MDBList fetch"] = time.monotonic() - stage_start
    else:
        print("MDBLIST_KEY not set, skipping external ratings", file=sys.stderr)

    # -- write phase: one connection, opened only now ----------------------
    stage_start = time.monotonic()
    print("Writing to Turso...", file=sys.stderr)
    con = connect()
    if INGEST_MODE == "full":
        write_full(con, rows)
    else:
        write_daily(
            con,
            rows,
            delete_tconsts,
            ratings,
            [t.tconst for t in db_titles if t.tconst not in deleted],
        )
    write_history_and_ratings(con, external, today.toordinal())
    con.execute(RUNS_SCHEMA)
    con.execute(
        "INSERT OR REPLACE INTO ingest_runs VALUES (?, ?, ?)",
        [
            today.toordinal(),
            INGEST_MODE,
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        ],
    )
    con.execute(UNMATCHED_SCHEMA)
    chunked_insert(
        con,
        "INSERT OR REPLACE INTO unmatched_titles",
        [(*key, today.toordinal()) for key in unmatched],
        4,
    )
    total_titles = con.execute("SELECT COUNT(*) FROM titles").fetchone()[0]
    oldest = con.execute("SELECT MIN(last_enriched) FROM titles").fetchone()[0]
    # Trial numbers for the digital-release switch: recent movies (the only
    # ones the addon's digital filter applies to), by what each signal says.
    trial = con.execute(
        """
        SELECT COUNT(*),
               SUM(ott_released_in_india = 1),
               SUM(digital_anywhere = 1),
               SUM(digital_anywhere = 1 AND ott_released_in_india = 0),
               SUM(digital_anywhere = 0 AND ott_released_in_india = 1)
        FROM titles
        WHERE title_type = 'movie' AND release_date >= ? AND release_date <= ?
        """,
        [(today - timedelta(days=60)).isoformat(), today_str],
    ).fetchone()
    con.commit()
    con.close()
    stage_times["Turso write + commit"] = time.monotonic() - stage_start

    existing = {t.tconst for t in db_titles}
    added = sum(1 for row in rows if row.tconst not in existing)
    print("\nSummary:", file=sys.stderr)
    print(f"  mode: {INGEST_MODE}{' + sweep' if sweep else ''}", file=sys.stderr)
    print(
        f"  titles: {total_titles} total, +{added} added, "
        f"{len(rows) - added} refreshed, {len(delete_tconsts)} removed",
        file=sys.stderr,
    )
    if INGEST_MODE == "daily":
        print(
            f"  enriched: {len(recent)} recent, {len(new)} new, "
            f"{len(unseen)} sweep-unseen, {len(stalest)} stalest",
            file=sys.stderr,
        )
    if oldest:
        print(f"  oldest last_enriched: {date.fromordinal(oldest)}", file=sys.stderr)
    print(
        f"  movies released in the last 60 days: {trial[0]} -- digital by release "
        f"date: {trial[1] or 0}, by JustWatch: {trial[2] or 0}, JustWatch only: "
        f"{trial[3] or 0}, release date only: {trial[4] or 0}",
        file=sys.stderr,
    )
    print(
        f"  requests: TMDB {REQUEST_COUNTS['tmdb']}, MDBList {REQUEST_COUNTS['mdblist']}, "
        "IMDb 1",
        file=sys.stderr,
    )
    for label, elapsed in stage_times.items():
        print(f"  {label}: {elapsed:.1f}s", file=sys.stderr)
    print(f"  TOTAL: {time.monotonic() - run_start:.1f}s", file=sys.stderr)
    print("Done.")


if __name__ == "__main__":
    main()
