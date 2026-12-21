"""Offline tests for tmdb-rename.py (no TMDb access, temp folders only)."""

import importlib.util
import os
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "tmdb-rename.py"
_spec = importlib.util.spec_from_file_location("tmdb_rename", SCRIPT)
tr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tr)

FAKE_TOKEN = "eyJhbGciOiJIUzI1NiJ9.e30.sig"


@pytest.fixture
def renamer(tmp_path, monkeypatch):
    # Keep the real ~/.tmdb_manual_mappings.json out of the tests.
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    r = tr.MediaRenamer(FAKE_TOKEN, interactive=False)

    def no_network(endpoint, params=None, _retries=0):
        raise AssertionError(f"unexpected TMDb request: {endpoint}")

    monkeypatch.setattr(r, "_tmdb_request", no_network)
    return r


def make_video(path: Path, size_mb: int = 150) -> Path:
    """Create a sparse file that passes the MIN_VIDEO_SIZE_MB filter."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        f.truncate(size_mb * tr.MB)
    return path


def movie_result(folder: Path, match: "tr.MediaMatch") -> "tr.ScanResult":
    return tr.ScanResult(
        path=folder, folder_name=folder.name, detected_type=tr.MediaType.MOVIE,
        extracted_title=match.title, extracted_year=match.year, videos=[],
        matches=[match], selected_match=match, status=tr.MatchStatus.AUTO,
    )


# ---------- title extraction ----------

@pytest.mark.parametrize("name, expected", [
    ("Super-Hero", ("Super-Hero", None)),
    ("Bug-Man (2015)", ("Bug-Man", "2015")),
    ("X-Team", ("X-Team", None)),
    ("My.Awesome.Movie.2010.1080p.BluRay.x264-GRP", ("My Awesome Movie", "2010")),
    ("grp-my.awesome.movie.mkv", ("my awesome movie", None)),
    ("ABC-My.Awesome.Movie", ("My Awesome Movie", None)),
    ("super-hero.2002.german.dl.1080p.bluray.x264-grp", ("super-hero", "2002")),
    ("Road Race 2000", ("Road Race 2000", None)),
])
def test_extract_title_year(renamer, name, expected):
    assert renamer._extract_title_year(name) == expected


def test_apostrophe_s_number_is_not_a_season(renamer):
    assert renamer._parse_episode("Robber's 11 (2001).mkv") is None
    assert renamer._extract_season_info("Robber's 11") is None


def test_parse_episode_standard(renamer):
    ep = renamer._parse_episode("My.Show.S02E05.1080p.mkv")
    assert (ep.season, ep.episode) == (2, 5)


def test_file_episode_marker_beats_multi_season_parent(renamer):
    season, _ = renamer._season_inference_details(Path("/lib/My Show S01-S03/My.Show.S02E01.mkv"))
    assert season == 2


def test_season_folder_used_when_file_has_no_season(renamer):
    season, _ = renamer._season_inference_details(Path("/lib/My Show/Season 3/Episode 04.mkv"))
    assert season == 3


@pytest.mark.parametrize("name, expected", [
    ("Movie.de.srt", ".de"),
    ("Movie.German.DL.en.srt", ".en"),
    ("Movie.ger.forced.srt", ".de.forced"),
    ("Movie.German.DL.1080p-GRP.srt", ".de"),
    ("Movie.srt", ""),
    ("Let.It.Be.1970.srt", ""),
    ("It.2017.srt", ""),
    ("Movie.de.forced.srt", ".de.forced"),
])
def test_sub_lang(renamer, name, expected):
    assert renamer._sub_lang(name) == expected


def test_ebook_keyword_is_word_bounded(renamer):
    assert renamer._extract_title_year("The Notebook 2004") != (None, None)
    assert renamer._extract_title_year("Some Author - eBook") == (None, None)


def test_hard_links_are_not_same_file(renamer, tmp_path):
    a = tmp_path / "a.mkv"
    a.write_text("x")
    os.link(a, tmp_path / "b.mkv")
    assert not renamer._is_same_file(a, tmp_path / "b.mkv")


# ---------- manual lookup ----------

def test_saved_tmdb_mapping_resolves_by_id(renamer, monkeypatch):
    calls = []

    def fake_lookup(tmdb_id, prefer="movie"):
        calls.append((tmdb_id, prefer))
        return tr.MediaMatch(tmdb_id, None, "My Movie", "My Movie", "2010", "movie")

    monkeypatch.setattr(renamer, "_lookup_by_tmdb_id", fake_lookup)
    match = renamer._manual_lookup("tmdb4242")
    assert match.tmdb_id == 4242
    assert calls == [(4242, "movie")]


def test_manual_imdb_input_uses_tmdb_title(renamer, monkeypatch):
    found = tr.MediaMatch(7, "tt1234567", "My Movie", "My Movie", "2010", "movie")
    monkeypatch.setattr(renamer, "_manual_lookup", lambda m, prefer="movie": found)
    match = renamer._manual_lookup_direct("TT1234567", "My.Movie.2010.1080p-GRP")
    assert match is found


def test_manual_imdb_input_falls_back_to_placeholder(renamer, monkeypatch):
    monkeypatch.setattr(renamer, "_manual_lookup", lambda m, prefer="movie": None)
    match = renamer._manual_lookup_direct("imdb:tt1234567", "My Movie", prefer="tv")
    assert (match.imdb_id, match.title, match.media_type) == ("tt1234567", "My Movie", "tv")


def test_lookup_by_tmdb_id_prefers_tv(renamer, monkeypatch):
    seen = []

    def fake_request(endpoint, params=None, _retries=0):
        seen.append(endpoint)
        if endpoint == "/tv/5":
            return {"id": 5, "name": "My Show", "original_name": "My Show", "first_air_date": "2011-01-01"}
        if endpoint.endswith("/external_ids"):
            return {"imdb_id": "tt7654321"}
        return {"id": 5, "title": "Other Movie", "release_date": "1999-01-01"}

    monkeypatch.setattr(renamer, "_tmdb_request", fake_request)
    match = renamer._lookup_by_tmdb_id(5, prefer="tv")
    assert (match.title, match.media_type, match.imdb_id) == ("My Show", "tv", "tt7654321")
    assert seen[0] == "/tv/5"


# ---------- scanning ----------

def test_tmdbid_named_folder_is_done(renamer, tmp_path):
    folder = tmp_path / "lib" / "My Movie (2010) [tmdbid-4242]"
    make_video(folder / "My Movie (2010) [tmdbid-4242].mkv")
    assert renamer.scan_folder(folder).status == tr.MatchStatus.DONE


# ---------- renaming ----------

def test_movie_folder_rename_counts_once(renamer, tmp_path):
    folder = tmp_path / "lib" / "My.Movie.2010.1080p.BluRay.x264-GRP"
    make_video(folder / "grp-mymovie.mkv")
    (folder / "grp-mymovie.de.srt").write_text("1")
    match = tr.MediaMatch(4242, "tt1234567", "My Movie", "My Movie", "2010", "movie")
    result = movie_result(folder, match)

    ok, skip, err = renamer.execute_renames([result], dry_run=False)

    assert (ok, skip, err) == (1, 0, 0)
    target = tmp_path / "lib" / "My Movie (2010) [imdbid-tt1234567]"
    assert sorted(p.name for p in target.iterdir()) == [
        "My Movie (2010) [imdbid-tt1234567].de.srt",
        "My Movie (2010) [imdbid-tt1234567].mkv",
    ]
    assert result.status == tr.MatchStatus.RENAMED


def test_case_only_rename(renamer, tmp_path):
    folder = tmp_path / "lib" / "my movie (2010) [imdbid-tt1234567]"
    make_video(folder / "my movie (2010) [imdbid-tt1234567].mkv")
    match = tr.MediaMatch(4242, "tt1234567", "My Movie", "My Movie", "2010", "movie")

    ok, skip, err = renamer.execute_renames([movie_result(folder, match)], dry_run=False)

    assert (ok, skip, err) == (1, 0, 0)
    names = os.listdir(tmp_path / "lib")
    assert names == ["My Movie (2010) [imdbid-tt1234567]"]
    assert os.listdir(tmp_path / "lib" / names[0]) == ["My Movie (2010) [imdbid-tt1234567].mkv"]


def test_missing_imdb_falls_back_to_tmdbid(renamer, tmp_path, monkeypatch):
    folder = tmp_path / "lib" / "My.Movie.2010"
    make_video(folder / "movie.mkv")
    monkeypatch.setattr(renamer, "_get_imdb_id", lambda tmdb_id, media_type: None)
    match = tr.MediaMatch(4242, None, "My Movie", "My Movie", "2010", "movie")

    ok, _, err = renamer.execute_renames([movie_result(folder, match)], dry_run=False)

    assert (ok, err) == (1, 0)
    assert (tmp_path / "lib" / "My Movie (2010) [tmdbid-4242]").is_dir()


def test_main_movie_swap(renamer, tmp_path):
    folder = tmp_path / "lib" / "My.Movie.2010"
    target_name = "My Movie (2010) [imdbid-tt1234567].mkv"
    make_video(folder / target_name, size_mb=120)      # wrong file has target name
    make_video(folder / "main.mkv", size_mb=300)
    match = tr.MediaMatch(4242, "tt1234567", "My Movie", "My Movie", "2010", "movie")

    ok, _, err = renamer.execute_renames([movie_result(folder, match)], dry_run=False)

    assert (ok, err) == (1, 0)
    new_dir = tmp_path / "lib" / "My Movie (2010) [imdbid-tt1234567]"
    assert (new_dir / target_name).stat().st_size == 300 * tr.MB
    assert (new_dir / "main.mkv").stat().st_size == 120 * tr.MB


def test_series_multi_season_pack(renamer, tmp_path):
    folder = tmp_path / "lib" / "My.Show.S01-S02.German.1080p"
    make_video(folder / "My.Show.S01E01.mkv")
    make_video(folder / "My.Show.S02E01.mkv")
    match = tr.MediaMatch(99, "tt7654321", "My Show", "My Show", "2011", "tv")
    result = tr.ScanResult(
        path=folder, folder_name=folder.name, detected_type=tr.MediaType.SERIES,
        extracted_title="My Show", extracted_year=None, videos=[], matches=[match],
        selected_match=match, status=tr.MatchStatus.AUTO, season_number=1,
    )

    ok, _, err = renamer.execute_renames([result], dry_run=False)

    assert (ok, err) == (1, 0)
    root = tmp_path / "lib" / "My Show (2011) [imdbid-tt7654321]"
    assert (root / "Season 01" / "My.Show.S01E01.mkv").exists()
    assert (root / "Season 02" / "My.Show.S02E01.mkv").exists()


# ---------- interactive UI ----------

def feed(monkeypatch, answers):
    it = iter(answers)
    monkeypatch.setattr("builtins.input", lambda prompt="": next(it))


def ui_results(tmp_path):
    a = tr.MediaMatch(1, "tt1234567", "My Movie", "My Movie", "2010", "movie")
    b = tr.MediaMatch(2, "tt7654321", "My Movie", "My Movie", "1985", "movie")
    mk = lambda name, typ, status, matches=(), sel=None, items=None: tr.ScanResult(
        path=tmp_path / name, folder_name=name, detected_type=typ, extracted_title="My Movie",
        extracted_year="2010", videos=[], matches=list(matches), selected_match=sel,
        status=status, collection_items=items)
    item = tr.CollectionItem(None, tmp_path / "Coll" / "x1.mkv", 2.0, "Film One", "2001", [])
    return [
        mk("Ready", tr.MediaType.MOVIE, tr.MatchStatus.AUTO, [a], a),
        mk("Unsure1", tr.MediaType.MOVIE, tr.MatchStatus.UNSURE, [a, b]),
        mk("Unsure2", tr.MediaType.MOVIE, tr.MatchStatus.UNSURE, [a, b]),
        mk("Coll", tr.MediaType.COLLECTION, tr.MatchStatus.MANUAL, items=[item]),
    ]


def test_skipping_collection_does_not_duplicate_it(renamer, tmp_path, monkeypatch):
    results = ui_results(tmp_path)
    # Enter: open items -> skip Unsure1, skip Unsure2, skip collection -> quit
    feed(monkeypatch, ["", "0", "0", "0", "q"])
    out = renamer.interactive_review(results, dry_run=True)
    assert [r.folder_name for r in out] == ["Ready", "Unsure1", "Unsure2", "Coll"]
    assert out[3].status == tr.MatchStatus.SKIP


def test_q_in_item_prompt_returns_to_menu(renamer, tmp_path, monkeypatch):
    results = ui_results(tmp_path)
    # Enter: pick #2 for Unsure1, q on Unsure2 -> back to menu -> quit
    feed(monkeypatch, ["", "2", "q", "q"])
    out = renamer.interactive_review(results, dry_run=True)
    assert out[1].status == tr.MatchStatus.AUTO and out[1].selected_match.year == "1985"
    assert out[2].status == tr.MatchStatus.UNSURE


def test_execute_needs_confirmation(renamer, tmp_path, monkeypatch):
    results = ui_results(tmp_path)
    called = []
    monkeypatch.setattr(renamer, "execute_renames", lambda *a, **k: called.append(1) or (0, 0, 0))
    # x -> decline, q -> ready items pending -> confirm quit
    feed(monkeypatch, ["x", "n", "q", "y"])
    renamer.interactive_review(results, dry_run=False)
    assert called == []


# ---------- unknown year / hardcoded title parts ----------

def test_unknown_year_is_left_out(renamer, tmp_path):
    folder = tmp_path / "lib" / "My.Movie.1080p"
    make_video(folder / "movie.mkv")
    match = tr.MediaMatch(0, "tt1234567", "My Movie", "", "", "movie")

    ok, _, err = renamer.execute_renames([movie_result(folder, match)], dry_run=False)

    assert (ok, err) == (1, 0)
    assert (tmp_path / "lib" / "My Movie [imdbid-tt1234567]").is_dir()


def test_named_folder_without_year_is_done(renamer, tmp_path):
    folder = tmp_path / "lib" / "My Movie [imdbid-tt1234567]"
    make_video(folder / "My Movie [imdbid-tt1234567].mkv")
    assert renamer.scan_folder(folder).status == tr.MatchStatus.DONE


def test_german_title_words_are_kept(renamer):
    assert renamer._extract_title_year("Die Legende von Irgendwo 2010 German 1080p") == (
        "Die Legende von Irgendwo", "2010")
