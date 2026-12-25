import pandas as pd
from nfl_data_loader.utils.utils import find_year_for_season

from src.extracts.approximate_value import (AV_DIR, FIRST_WORKED_OUT_SEASON, NFLVERSE, TRAIN_FROM, load_games,
                                            read_approximate_value, season_is_complete, train, work_out_season)


def approximate_value_runner():
    """
    Work out AV for every finished season from 2025 that has none yet. A season's AV is the previous-season input
    for the next one, so a season still being played is left alone.
    """
    games = load_games()
    todo = [season for season in range(FIRST_WORKED_OUT_SEASON, find_year_for_season() + 1)
            if season_is_complete(games, season) and read_approximate_value(season).empty]
    if not todo:
        print('Approximate value up to date')
        return
    players = pd.read_parquet(f'{NFLVERSE}/players/players.parquet', columns=['gsis_id', 'pfr_id'])
    model = train(range(TRAIN_FROM, FIRST_WORKED_OUT_SEASON), games, players)
    for season in todo:
        path = AV_DIR / f'{season}.csv'
        saved = pd.read_csv(path) if path.exists() else None
        work_out_season(model, season, games, players, saved).to_csv(path, index=False)


if __name__ == '__main__':
    approximate_value_runner()
