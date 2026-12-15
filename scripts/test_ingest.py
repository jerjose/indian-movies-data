"""Unit tests for ingest.py's pure data-shaping functions.

Does NOT test fetch_all_candidates / enrich / fetch_imdb_ratings / main --
those need a real TMDB/IMDb/Turso connection and are integration-level,
exercised by actually running the pipeline (see the GitHub Actions workflow
and this session's manual workflow_dispatch test runs), not by a unit test.
"""

import json
import os
import sys

os.environ.setdefault("TMDB_KEY", "test-key")
os.environ.setdefault("TURSO_DATABASE_URL", "libsql://test.example")
os.environ.setdefault("TURSO_AUTH_TOKEN", "test-token")

sys.path.insert(0, os.path.dirname(__file__))
import ingest


def test_digital_release_date_true_for_in_digital_release():
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "IN",
                    "release_dates": [
                        {"type": 4, "release_date": "2026-01-01T00:00:00Z"}
                    ],
                }
            ]
        }
    }
    assert ingest.earliest_digital_release_date(details) <= "2026-06-01"


def test_digital_release_date_true_for_physical_release():
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "IN",
                    "release_dates": [
                        {"type": 5, "release_date": "2026-01-01T00:00:00Z"}
                    ],
                }
            ]
        }
    }
    assert ingest.earliest_digital_release_date(details) <= "2026-06-01"


def test_digital_release_date_any_country():
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "US",
                    "release_dates": [
                        {"type": 4, "release_date": "2026-01-01T00:00:00Z"}
                    ],
                }
            ]
        }
    }
    assert ingest.earliest_digital_release_date(details) <= "2026-06-01"


def test_digital_release_date_false_for_wrong_release_type():
    # type 3 is theatrical, not digital/physical
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "IN",
                    "release_dates": [
                        {"type": 3, "release_date": "2026-01-01T00:00:00Z"}
                    ],
                }
            ]
        }
    }
    assert (ingest.earliest_digital_release_date(details) or "9999") > "2026-06-01"


def test_digital_release_date_false_if_release_date_in_future():
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "IN",
                    "release_dates": [
                        {"type": 4, "release_date": "2027-01-01T00:00:00Z"}
                    ],
                }
            ]
        }
    }
    assert (ingest.earliest_digital_release_date(details) or "9999") > "2026-06-01"


def test_digital_release_date_false_for_no_release_dates():
    assert (ingest.earliest_digital_release_date({}) or "9999") > "2026-06-01"


def test_extract_cast_names_top_5_only():
    details = {
        "credits": {
            "cast": [{"name": f"Actor {i}"} for i in range(8)],
        }
    }
    names = json.loads(ingest.extract_cast_names(details))
    assert names == [f"Actor {i}" for i in range(5)]


def test_extract_cast_names_none_when_empty():
    assert ingest.extract_cast_names({"credits": {"cast": []}}) is None
    assert ingest.extract_cast_names({}) is None


def test_extract_cast_names_skips_entries_without_name():
    details = {"credits": {"cast": [{"name": "Actor A"}, {}, {"name": "Actor B"}]}}
    names = json.loads(ingest.extract_cast_names(details))
    assert names == ["Actor A", "Actor B"]


def test_extract_directors_movie_filters_by_job():
    details = {
        "credits": {
            "crew": [
                {"name": "Dir A", "job": "Director"},
                {"name": "Writer A", "job": "Writer"},
                {"name": "Dir B", "job": "Director"},
            ]
        }
    }
    names = json.loads(ingest.extract_directors(details, "movie"))
    assert names == ["Dir A", "Dir B"]


def test_extract_directors_series_uses_created_by():
    details = {"created_by": [{"name": "Creator A"}, {"name": "Creator B"}]}
    names = json.loads(ingest.extract_directors(details, "tv"))
    assert names == ["Creator A", "Creator B"]


def test_extract_directors_none_when_empty():
    assert ingest.extract_directors({"credits": {"crew": []}}, "movie") is None
    assert ingest.extract_directors({}, "tv") is None


def test_extract_trailer_key_finds_youtube_trailer():
    details = {
        "videos": {
            "results": [
                {"site": "YouTube", "type": "Teaser", "key": "teaser123"},
                {"site": "YouTube", "type": "Trailer", "key": "trailer123"},
                {"site": "Vimeo", "type": "Trailer", "key": "vimeo123"},
            ]
        }
    }
    assert ingest.extract_trailer_key(details) == "trailer123"


def test_extract_trailer_key_none_when_no_match():
    assert ingest.extract_trailer_key({"videos": {"results": []}}) is None
    assert ingest.extract_trailer_key({}) is None


def _movie_details(**overrides):
    base = {
        "external_ids": {"imdb_id": "tt123"},
        "title": "Some Film",
        "original_title": "Chila Padam",
        "release_date": "2026-03-15",
        "runtime": 128,
        "genres": [{"name": "Drama"}, {"name": "Thriller"}],
        "adult": False,
        "overview": "A plot.",
        "poster_path": "/p.jpg",
        "backdrop_path": "/b.jpg",
        "vote_average": 7.5,
        "vote_count": 120,
        "tagline": "A hook.",
        "credits": {
            "cast": [{"name": "Actor A"}],
            "crew": [{"name": "Dir A", "job": "Director"}],
        },
        "videos": {"results": []},
        "release_dates": {"results": []},
    }
    base.update(overrides)
    return base


def test_build_row_returns_none_without_imdb_id():
    details = _movie_details(external_ids={})
    assert ingest.build_row(details, "movie", "ml", {}, "2026-06-01") is None


def test_build_row_movie_shape():
    details = _movie_details()
    row = ingest.build_row(details, "movie", "ml", {"tt123": (8.1, 500)}, "2026-06-01")
    assert row.tconst == "tt123"
    assert row.title_type == "movie"
    assert row.language == "ml"
    assert row.name == "Some Film"
    assert row.original_name == "Chila Padam"
    assert row.release_date == "2026-03-15"
    assert row.runtime_minutes == 128
    assert json.loads(row.genres) == ["Drama", "Thriller"]
    assert row.is_adult == 0
    assert row.average_rating == 8.1
    assert row.num_votes == 500
    assert row.tmdb_rating == 7.5
    assert row.tmdb_vote_count == 120
    assert row.number_of_seasons is None
    assert row.number_of_episodes is None


def test_build_row_series_shape():
    details = _movie_details(
        title=None,
        name="Some Series",
        original_title=None,
        original_name="Chila Serial",
        release_date=None,
        first_air_date="2025-01-01",
        runtime=None,
        episode_run_time=[45],
        number_of_seasons=3,
        number_of_episodes=30,
        created_by=[{"name": "Creator A"}],
    )
    row = ingest.build_row(details, "tv", "ta", {}, "2026-06-01")
    assert row.title_type == "series"
    assert row.name == "Some Series"
    assert row.original_name == "Chila Serial"
    assert row.release_date == "2025-01-01"
    assert row.runtime_minutes == 45
    assert row.number_of_seasons == 3
    assert row.number_of_episodes == 30
    assert row.ott_released_in_india == 0  # always 0 for series, no such concept
    assert json.loads(row.directors) == ["Creator A"]


def test_build_row_no_rating_leaves_fields_none():
    details = _movie_details()
    row = ingest.build_row(details, "movie", "ml", {}, "2026-06-01")
    assert row.average_rating is None
    assert row.num_votes is None


def test_build_row_ott_flag_only_for_movies():
    details = _movie_details(
        release_dates={
            "results": [
                {
                    "iso_3166_1": "IN",
                    "release_dates": [{"type": 4, "release_date": "2026-01-01"}],
                }
            ]
        }
    )
    movie_row = ingest.build_row(details, "movie", "ml", {}, "2026-06-01")
    assert movie_row.ott_released_in_india == 1

    # Series details never carry release_dates (not requested).
    del details["release_dates"]
    series_row = ingest.build_row(details, "tv", "ml", {}, "2026-06-01")
    assert series_row.ott_released_in_india == 0


def test_title_row_field_count_matches_insert_placeholders():
    # SCHEMA/the INSERT statement in main() both assume this many columns
    # in this order -- if TitleRow's fields ever drift from that, this
    # catches it instead of a silent column-misalignment at write time.
    assert len(ingest.TitleRow._fields) == 29


# -- MDBList external ratings -------------------------------------------------


def _mdblist_item(tconst="tt1", **scores):
    return {
        "ids": {"imdb": tconst},
        "ratings": [
            {"source": source, "value": None, "score": score}
            for source, score in scores.items()
        ],
    }


def test_parse_mdblist_item_keeps_known_sources_in_column_order():
    item = _mdblist_item("tt1", imdb=72, letterboxd=64, tomatoes=50, tmdb=66, trakt=72)
    assert ingest.parse_mdblist_item(item) == ("tt1", 50, None, 64, 66)


def test_parse_mdblist_item_none_without_imdb_id_or_scores():
    assert ingest.parse_mdblist_item({"ids": {}, "ratings": []}) is None
    assert (
        ingest.parse_mdblist_item(_mdblist_item("tt1", imdb=80, tomatoes=None)) is None
    )


def test_fetch_external_ratings_batches_by_kind(monkeypatch):
    calls = []

    def fake_batch(kind, tconsts):
        calls.append((kind, list(tconsts)))
        return [_mdblist_item(t, tmdb=70) for t in tconsts]

    monkeypatch.setattr(ingest, "mdblist_batch", fake_batch)
    monkeypatch.setattr(ingest, "MDBLIST_BATCH_SIZE", 2)
    rows = {"tt1": "movie", "tt2": "movie", "tt3": "movie", "tt4": "series"}
    results = ingest.fetch_external_ratings(rows)
    assert calls == [("movie", ["tt1", "tt2"]), ("movie", ["tt3"]), ("show", ["tt4"])]
    assert [r[0] for r in results] == ["tt1", "tt2", "tt3", "tt4"]


def test_fetch_external_ratings_stops_on_http_error(monkeypatch):
    def fake_batch(kind, tconsts):
        if tconsts == ["tt3"]:
            raise ingest.urllib.error.HTTPError("u", 429, "limit", {}, None)
        return [_mdblist_item(t, tmdb=70) for t in tconsts]

    monkeypatch.setattr(ingest, "mdblist_batch", fake_batch)
    monkeypatch.setattr(ingest, "MDBLIST_BATCH_SIZE", 2)
    rows = {"tt1": "movie", "tt2": "movie", "tt3": "movie", "tt4": "series"}
    results = ingest.fetch_external_ratings(rows)
    assert [r[0] for r in results] == ["tt1", "tt2"]


# -- JustWatch providers (watch/providers) -----------------------------------


def test_has_watch_providers_any_country_any_type():
    details = {
        "watch/providers": {
            "results": {"US": {"link": "x", "rent": [{"provider_id": 2}]}}
        }
    }
    assert ingest.has_watch_providers(details) is True


def test_has_watch_providers_false_when_only_links_or_empty():
    assert ingest.has_watch_providers({}) is False
    assert ingest.has_watch_providers({"watch/providers": {"results": {}}}) is False
    details = {"watch/providers": {"results": {"IN": {"link": "x", "flatrate": []}}}}
    assert ingest.has_watch_providers(details) is False


def test_earliest_digital_release_date_any_country():
    details = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "US",
                    "release_dates": [
                        {"type": 4, "release_date": "2026-03-01T00:00:00Z"},
                        {"type": 3, "release_date": "2026-01-01T00:00:00Z"},
                    ],
                },
                {
                    "iso_3166_1": "IN",
                    "release_dates": [
                        {"type": 4, "release_date": "2026-02-10T00:00:00Z"},
                    ],
                },
            ]
        }
    }
    assert ingest.earliest_digital_release_date(details) == "2026-02-10"
    assert ingest.earliest_digital_release_date({}) is None


def test_latest_season_date_skips_specials_and_future_seasons():
    details = {
        "seasons": [
            {"season_number": 0, "air_date": "2026-05-30"},
            {"season_number": 1, "air_date": "2024-01-01"},
            {"season_number": 2, "air_date": "2026-03-01"},
            {"season_number": 3, "air_date": "2026-09-01"},
            {"season_number": 4, "air_date": None},
        ]
    }
    assert ingest.latest_season_date(details, "2026-06-01") == "2026-03-01"
    assert ingest.latest_season_date({}, "2026-06-01") is None
