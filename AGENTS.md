# nfl-madden-data

Madden ratings matched to NFL players, gaps estimated, combined with approximate value, plus a Streamlit app.

## Where things live

- `madden_runner.py`: download, build and check ratings; `raw_approximate_value_runner.py`: AV
- `src/extracts/`: source readers; `src/transforms/madden.py`: raw to stage; `src/transforms/madden_registry.py`: player matching
- `src/modeling/estimator.py`: the final dataset; `src/checks.py`: checks before saving
- `app.py`: Streamlit app; `tests/`: tests; `data/`: committed data

## Run and test

Python 3.12.

```bash
pip install -r requirements.txt
pytest
python raw_approximate_value_runner.py <folder>   # AV from roster pages saved in a browser
python madden_runner.py              # current season and any missing dataset
python madden_runner.py 2025 2026    # rebuild named seasons
streamlit run app.py                 # needs streamlit, not in requirements.txt
```

`python madden_runner.py <season> --download` fetches ratings; run it by hand, once a season.

## Data rules

- Do not hand edit generated files:
  - `raw/`, `stage/`: written by `--download`
  - `processed/`, `dataset/`, `unsure_matches.csv`, `missed/missed.csv`: written by `madden_runner.py`
  - `data/pfr/approximate_value/`: 2024 and earlier are saved source data; later seasons are written by the AV runner from roster pages saved by hand
- `data/madden/manual_matches.csv` is the hand-edited file. A blank `season` applies to every season; a blank `player_id` blocks a wrong match. Rebuild the affected seasons afterwards.
- Save new data through `madden_runner.py`, so `src/checks.py` runs.
- The opener defaults to September 5 unless listed in `NFL_SEASON_OPENERS` in `src/transforms/madden_registry.py`.
- A scheduled job commits `data/` to `main` in August and September.

## Conventions

- A season is the NFL year, one less than the Madden title number.
- Players are keyed by `player_id` (GSIS id). The AV files' `player_id` is the Pro Football Reference id (`pfr_id` elsewhere).
- A season's estimates use only that season and earlier ones (except skills Madden had not yet added).

## Domain docs

Single-context. Read GLOSSARY.md before naming things and use its words; read docs/adr/ if present.
