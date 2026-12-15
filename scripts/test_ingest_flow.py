"""End-to-end test of ingest.main() in full and daily modes against a
local SQLite file (libsql opens local paths), with TMDB, IMDb and MDBList
replaced by fakes. Checks the SQL and the bookkeeping, not the APIs.
"""

import os
import sys
from datetime import date, timedelta

os.environ.setdefault("TMDB_KEY", "test-key")
os.environ.setdefault("TURSO_DATABASE_URL", "libsql://test.example")
os.environ.setdefault("TURSO_AUTH_TOKEN", "test-token")

sys.path.insert(0, os.path.dirname(__file__))
import ingest
import libsql
import pytest

TODAY = date.today()
OLD = "2001-05-01"
RECENT = (TODAY - timedelta(days=10)).isoformat()


class FakeTmdb:
    """A tiny TMDB: titles keyed by (media_type, tmdb_id)."""

    def __init__(self):
        self.titles = {}

    def add(
        self,
        media_type,
        tmdb_id,
        language,
        release_date,
        imdb_id,
        providers=False,
        **extra,
    ):
        self.titles[(media_type, tmdb_id)] = {
            "id": tmdb_id,
            "original_language": language,
            "release_date" if media_type == "movie" else "first_air_date": release_date,
            "title" if media_type == "movie" else "name": f"Title {tmdb_id}",
            "external_ids": {"imdb_id": imdb_id},
            "vote_average": 7.0,
            "vote_count": 100,
            "watch/providers": {
                "results": {"US": {"rent": [{"provider_id": 2}]}} if providers else {}
            },
            **extra,
        }

    def get(self, path, params):
        parts = path.strip("/").split("/")
        if parts[0] == "discover":
            media_type = parts[1]
            date_key = "release_date" if media_type == "movie" else "first_air_date"
            if "air_date.gte" in params:  # any episode aired in range
                date_key, date_param = "last_air_date", "air_date"
            else:
                date_param = ingest.DISCOVER_DATE_PARAM[media_type]
            gte, lte = params.get(f"{date_param}.gte"), params.get(f"{date_param}.lte")
            hits = [
                {"id": d["id"], date_key: d.get(date_key) or ""}
                for (mt, _), d in sorted(self.titles.items())
                if mt == media_type
                and d["original_language"] == params["with_original_language"]
                and (not gte or (d.get(date_key) and d[date_key] >= gte))
                and (not lte or (d.get(date_key) and d[date_key] <= lte))
            ]
            page = params["page"]
            return {
                "results": hits[(page - 1) * 20 : page * 20],
                "total_results": len(hits),
                "total_pages": max(1, -(-len(hits) // 20)),
            }
        media_type, tmdb_id = parts[0], int(parts[1])
        details = self.titles.get((media_type, tmdb_id))
        return details or {"success": False, "status_code": 34}


@pytest.fixture
def env(tmp_path, monkeypatch):
    tmdb = FakeTmdb()
    db_path = str(tmp_path / "test.db")
    imdb = {}
    monkeypatch.setattr(ingest, "tmdb_get", tmdb.get)
    monkeypatch.setattr(ingest, "fetch_imdb_ratings", lambda: imdb)
    monkeypatch.setattr(ingest, "connect", lambda: libsql.connect(db_path))
    monkeypatch.setattr(ingest, "MDBLIST_KEY", None)
    monkeypatch.setattr(ingest.time, "sleep", lambda _s: None)

    def run(mode, sweep="0", **settings):
        monkeypatch.setattr(ingest, "INGEST_MODE", mode)
        monkeypatch.setattr(ingest, "SWEEP", sweep)
        for name, value in settings.items():
            monkeypatch.setattr(ingest, name, value)
        ingest.main()
        con = libsql.connect(db_path)
        rows = con.execute(
            "SELECT tconst, average_rating, num_votes, last_enriched, tmdb_id "
            "FROM titles ORDER BY tconst"
        ).fetchall()
        con.close()
        return {r[0]: r[1:] for r in rows}

    return tmdb, imdb, run


def test_full_then_daily(env):
    tmdb, imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    tmdb.add("movie", 2, "ta", OLD, "tt002")
    tmdb.add("tv", 3, "hi", OLD, "tt003")
    tmdb.add("movie", 4, "en", OLD, "tt004")  # other language: never ingested
    imdb.update({"tt001": (8.0, 100), "tt002": (6.0, 50)})

    titles = run("full")
    assert set(titles) == {"tt001", "tt002", "tt003"}
    assert titles["tt001"][:2] == (8.0, 100)
    assert titles["tt001"][3] == 1  # tmdb_id stored

    # Next day: IMDb votes move, a new release appears, refresh 1 stale title.
    imdb["tt001"] = (8.2, 180)
    tmdb.add("movie", 5, "ml", RECENT, "tt005")
    titles = run("daily", DAILY_REFRESH=1)
    assert titles["tt001"][:2] == (8.2, 180)  # IMDb applied without re-enriching
    assert "tt005" in titles  # new release found by the recent window


def test_stalest_refresh_rotates(env):
    tmdb, _imdb, run = env
    for i in range(1, 5):
        tmdb.add("movie", i, "ml", OLD, f"tt00{i}")
    run("full")
    # Backdate everything so the rotation has an order to follow.
    con = ingest.connect()
    con.execute("UPDATE titles SET last_enriched = 1")
    con.commit()
    titles = run("daily", DAILY_REFRESH=2)
    refreshed = sorted(t for t, v in titles.items() if v[2] != 1)
    assert refreshed == ["tt001", "tt002"]  # ties broken by tconst
    titles = run("daily", DAILY_REFRESH=2)
    assert all(v[2] != 1 for v in titles.values())  # the other two next run


def test_sweep_adds_old_titles_and_verifies_unseen(env):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    tmdb.add("movie", 2, "ml", OLD, "tt002")
    tmdb.add("movie", 3, "ml", OLD, "tt003")
    run("full")

    tmdb.add("movie", 9, "ml", "1987-01-01", "tt009")  # old film newly on TMDB
    del tmdb.titles[("movie", 2)]  # deleted from TMDB
    tmdb.titles[("movie", 3)]["original_language"] = "te"  # language corrected
    titles = run("daily", sweep="1", DAILY_REFRESH=0)
    assert set(titles) == {"tt001", "tt009"}


def test_sweep_keeps_unseen_title_that_still_exists(env, monkeypatch):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    tmdb.add("movie", 2, "ml", None, "tt002")  # undated
    run("full")
    # Force date-splitting so the undated title is unreachable by discovery.
    monkeypatch.setattr(ingest, "DISCOVER_RESULT_CAP", 1)
    titles = run("daily", sweep="1", DAILY_REFRESH=0)
    assert set(titles) == {"tt001", "tt002"}


def test_discover_splits_past_cap(env, monkeypatch):
    tmdb, _imdb, _run = env
    for i in range(1, 8):
        tmdb.add("movie", i, "hi", f"20{10 + i}-01-01", f"tt{i:03}")
    monkeypatch.setattr(ingest, "DISCOVER_RESULT_CAP", 3)
    ids = sorted(r["id"] for r in ingest.discover("movie", "hi"))
    assert ids == list(range(1, 8))


def test_votes_history_snapshot(env):
    tmdb, imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    imdb["tt001"] = (8.0, 100)
    run("full")
    con = ingest.connect()
    rows = con.execute(
        "SELECT tconst, snapshot_date, num_votes FROM votes_history"
    ).fetchall()
    assert rows == [("tt001", TODAY.toordinal(), 100)]


def _digital(tconst):
    con = ingest.connect()
    row = con.execute(
        "SELECT digital_anywhere, digital_first_seen FROM titles WHERE tconst = ?",
        [tconst],
    ).fetchone()
    con.close()
    return row


def test_digital_first_seen_only_on_a_change(env, monkeypatch):
    tmdb, _imdb, run = env
    tmdb.add(
        "movie", 1, "ml", RECENT, "tt001", providers=True
    )  # digital at first sight
    tmdb.add("movie", 2, "ml", RECENT, "tt002")  # not digital yet
    run("full")
    assert _digital("tt001") == (1, None)  # no date: we don't know when
    assert _digital("tt002") == (0, None)

    later = TODAY + timedelta(days=3)

    class LaterDate(date):
        @classmethod
        def today(cls):
            return cls(later.year, later.month, later.day)

    monkeypatch.setattr(ingest, "date", LaterDate)
    tmdb.titles[("movie", 2)]["watch/providers"] = {
        "results": {"US": {"flatrate": [{"provider_id": 8}]}}
    }
    tmdb.titles[("movie", 1)]["watch/providers"] = {"results": {}}  # vanishes
    run("daily")
    assert _digital("tt002") == (1, later.toordinal())  # went digital: dated
    assert _digital("tt001") == (1, None)  # sticky

    run("full")  # a rebuild keeps both
    assert _digital("tt002") == (1, later.toordinal())
    assert _digital("tt001") == (1, None)


def test_daily_adds_new_columns(env):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001", providers=True)
    run("full")
    con = ingest.connect()
    con.execute("ALTER TABLE titles DROP COLUMN digital_release_date")
    con.commit()
    con.close()
    run("daily")
    con = ingest.connect()
    assert "digital_release_date" in ingest.table_columns(con, "titles")


def test_sweep_does_not_refetch_titles_without_imdb_id(env, monkeypatch):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    tmdb.add("movie", 2, "ml", OLD, None)  # no IMDb id: never a row
    run("full")

    fetched = []
    real_get = tmdb.get

    def spy(path, params):
        if not path.startswith("/discover"):
            fetched.append(path)
        return real_get(path, params)

    monkeypatch.setattr(ingest, "tmdb_get", spy)
    run("daily", sweep="1", DAILY_REFRESH=0)
    assert "/movie/2" not in fetched  # remembered from the full run

    # Once due, it's looked at again -- and becomes a row if linked by then.
    con = ingest.connect()
    con.execute("UPDATE unmatched_titles SET checked = 1")
    con.commit()
    tmdb.titles[("movie", 2)]["external_ids"]["imdb_id"] = "tt002"
    titles = run("daily", sweep="1", DAILY_REFRESH=0)
    assert "tt002" in titles


def test_unmatched_due_spreads_rechecks():
    assert not ingest.unmatched_due(0, 100, 129)
    assert ingest.unmatched_due(0, 100, 130)
    assert not ingest.unmatched_due(5, 100, 134)  # 30 + 5
    assert ingest.unmatched_due(5, 100, 135)


def test_backup_run_skips_when_today_already_done(env, monkeypatch):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    run("full")

    calls = []
    monkeypatch.setattr(ingest, "tmdb_get", lambda p, q: calls.append(p) or {})
    run("daily", SKIP_IF_DONE_TODAY=True)
    assert calls == []  # exited before any request


def test_backup_run_works_when_nothing_ran_today(env):
    tmdb, _imdb, run = env
    tmdb.add("movie", 1, "ml", OLD, "tt001")
    run("full")
    con = ingest.connect()
    con.execute("DELETE FROM ingest_runs")
    con.commit()
    tmdb.add("movie", 2, "ml", RECENT, "tt002")
    titles = run("daily", SKIP_IF_DONE_TODAY=True)
    assert "tt002" in titles


def test_discover_split_still_reaches_undated_titles(env, monkeypatch):
    tmdb, _imdb, _run = env
    for i in range(1, 8):
        tmdb.add("movie", i, "hi", f"20{10 + i}-01-01", f"tt{i:03}")
    tmdb.add("movie", 50, "hi", None, "tt050")  # undated
    monkeypatch.setattr(ingest, "DISCOVER_RESULT_CAP", 3)
    ids = sorted(r["id"] for r in ingest.discover("movie", "hi"))
    assert ids == [*range(1, 8), 50]


def test_daily_refreshes_airing_series_and_records_new_season(env):
    tmdb, _imdb, run = env
    tmdb.add(
        "tv", 7, "ml", OLD, "tt007", seasons=[{"season_number": 1, "air_date": OLD}]
    )
    run("full")
    # A new season starts on an old show: only the airing query can see it.
    tmdb.titles[("tv", 7)].update(
        last_air_date=RECENT,
        seasons=[
            {"season_number": 0, "air_date": TODAY.isoformat()},
            {"season_number": 1, "air_date": OLD},
            {"season_number": 2, "air_date": RECENT},
        ],
    )
    run("daily", DAILY_REFRESH=0)
    con = ingest.connect()
    got = con.execute(
        "SELECT latest_season_date FROM titles WHERE tconst = 'tt007'"
    ).fetchone()[0]
    assert got == RECENT
