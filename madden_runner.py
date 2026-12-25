import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd
from nfl_data_loader.utils.utils import find_year_for_season

from src.checks import check_dataset
from src.extracts.approximate_value import load_games
from src.extracts.madden import make_raw_madden
from src.modeling import estimator
from src.transforms import madden, madden_registry

DATA_DIR = Path(__file__).resolve().parent / 'data' / 'madden'
FIRST_SEASON = 2001


def seasons_to_build(data_dir):
    """The current season and any with no dataset yet, once its ratings are downloaded. Finished seasons stay as saved."""
    current = find_year_for_season()
    return [s for s in range(FIRST_SEASON, current + 1)
            if (data_dir / 'stage' / f'{s}.csv').exists()
            and (s == current or not (data_dir / 'dataset' / f'{s}.parquet').exists())]


def download(seasons):
    """Fetch the launch ratings and standardise them. Run by hand once a season, never by the scheduled job."""
    for season, df in make_raw_madden(seasons).items():
        if df.empty:
            raise ValueError(f'Nothing saved. No ratings downloaded for {season}')
        df.to_csv(f'{madden.MADDEN_DIR}/raw/{season}.csv', index=False)
    for season, df in madden.make_stage_madden(seasons).items():
        df.to_csv(f'{madden.MADDEN_DIR}/stage/{season}.csv', index=False)


def build(seasons):
    for season, df in madden_registry.make_processed_madden(seasons).items():
        df.to_csv(f'{madden_registry.MADDEN_DIR}/processed/{season}.csv', index=False)
    for season, df in estimator.make_dataset_madden(seasons).items():
        df.to_parquet(f'{estimator.MADDEN_DIR}/dataset/{season}.parquet', index=False)


def madden_runner(seasons=None, data_dir=DATA_DIR, fetch=False):
    """Build in a copy of the data, check it, and only then replace the saved files."""
    seasons = seasons or seasons_to_build(data_dir)
    modules = (madden, madden_registry, estimator)
    original = [m.MADDEN_DIR for m in modules]
    with tempfile.TemporaryDirectory() as tmp:
        copy = Path(tmp) / 'madden'
        shutil.copytree(data_dir, copy)
        try:
            for module in modules:
                module.MADDEN_DIR = copy
            if fetch:
                download(seasons)
            if seasons:  # with nothing to build the checks still run, so a missing season is reported
                build(seasons)
        finally:
            for module, path in zip(modules, original):
                module.MADDEN_DIR = path
        dataset = pd.concat([pd.read_parquet(p) for p in sorted((copy / 'dataset').glob('*.parquet'))])
        rosters = pd.concat([pd.read_csv(p, usecols=['season', 'player_id'])
                             for p in sorted((copy / 'processed').glob('*.csv'))])
        check_dataset(dataset, load_games(), rosters)
        # the hand-made matches are only read, so an edit saved during the build survives
        shutil.copytree(copy, data_dir, dirs_exist_ok=True, ignore=shutil.ignore_patterns('manual_matches.csv'))


if __name__ == '__main__':
    # name seasons to rebuild them, for example after adding a hand-made match; --download fetches them first
    args = sys.argv[1:]
    madden_runner([int(a) for a in args if a != '--download'], fetch='--download' in args)
