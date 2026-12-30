# NFL Madden Data Analytics Platform

[![Streamlit App](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://nfl-madden-app.streamlit.app/)

Madden player ratings for the 2001 to 2026 NFL seasons, matched to NFL players and combined with approximate value (AV). Every rostered player has a rating: Madden's where there is one, an estimate where there is not. A Streamlit app browses the result.

## Data sources

- Madden launch ratings from [maddenratings.net](https://www.maddenratings.net)
- [nflverse](https://github.com/nflverse/nflverse-data): rosters, players, schedules, snap counts, season stats
- Pro Football Reference approximate value (saved files)
- [nfl-data-loader](https://github.com/theedgepredictor/nfl-data-loader): player and combine data, mappings, season helpers

## Data layout

A season is the NFL year, so Madden 27 is season 2026.

| Path | Seasons | Content |
|---|---|---|
| `data/madden/raw/{season}.csv` | 2001-2026 | ratings as downloaded; columns differ by year |
| `data/madden/stage/{season}.csv` | 2001-2026 | standard column names, with a `madden_id` that can repeat |
| `data/madden/processed/{season}.csv` | 2001-2026 | one row per rostered player with matched ratings, blank where unmatched |
| `data/madden/dataset/{season}.parquet` | 2001-2026 | every rostered player with all ratings filled |
| `data/madden/manual_matches.csv` | | hand-reviewed names the matching rules cannot settle |
| `data/madden/unsure_matches.csv` | | pairs left unmatched, for review |
| `data/madden/match_counts.csv` | | rated players per season and team, before and after one-to-one matching |
| `data/madden/missed/missed.csv` | | ratings matched to no player |
| `data/pfr/approximate_value/{season}.csv` | 2000-2025 | `player_id` (Pro Football Reference id), `name`, `team`, `season`, `approximate_value` |

Dataset rows carry `player_id`, `madden_id`, `pfr_id`, name, position, team, `last_season_av`, `overallrating`, the skill ratings, and:

- `rating_source`: `madden` or `estimated`
- `rating_method`: `madden`, `last_rating_plus_age` or `group_average`
- `estimated_skills`: the skills Madden did not give this player

A season's estimates use only that season and earlier ones. The exception is a skill that no season so far had, which is taken from the first later season that has it.

## Running

Python 3.12. No environment variables are needed.

```bash
git clone https://github.com/theedgepredictor/nfl-madden-data.git
cd nfl-madden-data
pip install -r requirements.txt
```

| Task | Command |
|---|---|
| Collect the prior season with Firecrawl | `python raw_approximate_value_runner.py` |
| Build the current season and any missing dataset | `python madden_runner.py` |
| Rebuild named seasons, for example after a manual match | `python madden_runner.py 2025 2026` |
| Download a new season's ratings, then build it | `python madden_runner.py 2026 --download` |
| Tests (some read nflverse files, so need network) | `pytest` |
| App (install `streamlit` first; it is not in `requirements.txt`) | `streamlit run app.py` |

The build works in a copy of `data/madden`, checks it, and replaces the saved files only if every check passes.

## Annual AV collection

On April 1 at 11:43 UTC, **Collect prior-season AV** requests the previous NFL season from PFR through Firecrawl. The job runs only on main. The first target after the 2026 season is 2026 in April 2027. Collection uses the Actions secret `FIRECRAWL_API_KEY` and can consume credits. A saved season is skipped. Manual runs before March are rejected by the runner.

Check the validated-season-av artifact against the season roster before adding the CSV to `data/pfr/approximate_value/` by pull request. The job cannot push. Review player IDs, team counts, transfers and missing participants. Partial teams, bad IDs, unknown AV and conflicting rows fail collection. Repeated identical team rows count once. Keep the previous files on failure, investigate the reported team and retry after correcting the cause. Never delete an existing source to force collection.

Historical input stays intact. The reader excludes ambiguous totals and reports the number of affected IDs. A blank prior AV is unknown. Rebuild the following season with the Madden runner after accepting a correction.

## Automation

- `.github/workflows/madden_data_trigger.yaml`: at 06:00 UTC daily from August through February, or by hand; runs the Madden build and commits the data to `main`. It does not download ratings.
- `.github/workflows/tests.yaml`: runs `pytest` on pull requests.

## Related repositories

[nfl-data-loader](https://github.com/theedgepredictor/nfl-data-loader) is used here as a dependency, and it reads `data/madden/dataset` and `data/pfr/approximate_value` from this repository's `main` branch.

## Links

- [Live Application](https://nfl-madden-app.streamlit.app/)
- [Data Source](https://www.maddenratings.net)

## TODO List

1. Finalize data source list per season (with null counts)
2. Explain steps (Jupyter Notebooks or markdown files)
3. Better previous year AV imputation
4. Add previous year awards (made_playoffs, probowl, sb_champ, etc) sportreference
   1. https://www.pro-football-reference.com/awards/
   2. https://www.pro-football-reference.com/years/2023/allpro.htm
   3. https://www.pro-football-reference.com/years/2023/probowl.htm
   4. https://www.pro-football-reference.com/awards/awards_2023.htm
