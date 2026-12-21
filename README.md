# TMDb Rename Tool

Command-line helper for renaming movie and TV folders using TMDb/IMDb metadata.

Standard target format:

- Movies: `Title (Year) [imdbid-tt######]`
- Series root: `Series Title (Year) [imdbid-tt######]`
- Series seasons inside root: `Season 01`, `Season 02`, ...

## Requirements

- Python 3.10+
- TMDb API Read Access Token (v4 auth)

## Setup

1. Get your TMDb token: <https://www.themoviedb.org/settings/api>
2. Configure token with one of these methods:

```sh
export TMDB_ACCESS_TOKEN="eyJ..."
```

or store it in `~/.tmdb_token`.

## Usage

```sh
python3 tmdb-rename.py /path/to/library
```

Useful options:

- `-x`, `--execute`  Perform real renaming (default is dry-run preview)
- `-n`, `--no-interactive`  No prompts, process automatically matched entries
- `-s`, `--single`  Treat each input path as one folder (no child-folder scan)
- `-t`, `--token`  Override token for this run
- `--debug-series`  Show detailed season inference/move decisions per file
- `--no-series-batch`  Disable grouping of multiple season folders of same series

Without an IMDb link on TMDb the target becomes `Title (Year) [tmdbid-NNNN]`.
Folders already in `[imdbid-...]` or `[tmdbid-...]` format are reported as done.
If the year is unknown (e.g. a manual ID TMDb could not resolve) it is left out
instead of writing `(0000)`.

## Development

Offline test suite (no TMDb token or network needed):

```sh
uv run pytest
```

## Series Handling

- Season/episode patterns like `S01E02`, `1x02`, `E02`, `EP02`, `Folge 02`, `Episode 02` are recognized.
- Episode files are organized into `Season XX` folders under one series root.
- Existing episode filenames are preserved (no forced renaming for episode files).
- When multiple source folders (e.g. `S01`, `S02`, `S03`) match the same series, they are merged into one series root.
- A series spread over several season folders only needs one confirmation: the match is applied to the remaining folders of that series automatically. Press `b` in the review menu to accept all pending series groups at once.
- Scene leftovers are cleaned during series import (e.g. `sample` video files, `.sfv`, `.par2`, checksum sidecar files).
- Console output includes:
   - `SERIES ROOT` when a new series root is created
   - `SERIES MERGE` when another source folder is merged into an existing root
   - `SERIES SUMMARY` at the end (sorted by IMDb ID)

## Interactive Review

```
<Enter>  Handle open items (uncertain folders + collections)
x        Rename all ready folders (dry-run unless -x is given)
b        Accept all pending series batches
1,3,5    Review specific numbers
a        Review all
l        Show list
q        Quit
```

`x` only renames folders with a confirmed match. Collections are listed
separately in the status line (`📦 Collections`) and are **not** renamed by
`x` — use `<Enter>` or `a` to review them film by film.

- `q` inside an item or collection prompt returns to this menu; decisions made
  so far are kept, and a half-reviewed collection stays open.
- With `-x`, `x` asks for confirmation before renaming on disk, and `q` asks
  before quitting while ready folders are still unrenamed.
- Above 40 entries the full list is only printed on `l`.

## Manual Input

When no match is found or you want to override, press `m` (`x` also works). You can enter:

- **IMDb ID**: `tt0120188` or `imdb:tt0120188`
- **TMDb ID**: `12345` or `tmdb:12345`
- **Title**: `Movie Title` (triggers TMDb search)

Manual mappings are saved to `~/.tmdb_manual_mappings.json` and automatically reused on future scans.

## Detection Notes

- Audiobook/book-like folders are skipped.
- Video files smaller than 100 MB are ignored.
- Supported video/subtitle extensions are processed (`.mkv`, `.mp4`, `.avi`, `.m4v`, `.nfo`, `.srt`, ...).
- German umlauts (ü, ö, ä) are handled for both directions (ue → ü and ü → ue).
- Films without IMDb link in TMDb are supported (uses tmdb-XXXXX format).
- A season marker (`S03`, `Season 3`, `Staffel 3`) in the folder name, the parent
  folder or a subfolder wins over the collection/movie heuristics, so a season
  pack is never mistaken for a collection — even when the episode filenames
  carry no `SxxExx`.

## License

- MIT (see [LICENSE](LICENSE))
