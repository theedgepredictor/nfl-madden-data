"""Checks the new dataset has to pass before it replaces the saved files."""
import datetime

import pandas as pd

MIN_REAL_RATINGS = 1800
# earlier rosters have no practice squads and hold about 2,000 players, too few to ever reach the floor
FLOOR_FROM_SEASON = 2016


def check_dataset(dataset, games, rosters, today=None):
    """Raise ValueError naming every failed check. `dataset` and `rosters` hold every season's rows together."""
    today = today or datetime.date.today()
    failures = []
    if dataset['overallrating'].isna().any():
        failures.append(f"{dataset['overallrating'].isna().sum()} rostered players have no rating")
    if not dataset['overallrating'].dropna().between(0, 99).all():
        failures.append('Overall ratings outside 0-99')
    keys = ['season', 'player_id']
    left_out = ~pd.MultiIndex.from_frame(rosters[keys]).isin(pd.MultiIndex.from_frame(dataset[keys]))
    if left_out.any():
        failures.append(f'{left_out.sum()} rostered players are left out')
    ids = dataset[['madden_id', 'player_id']].drop_duplicates()
    if ids['madden_id'].isna().any() or ids['madden_id'].duplicated().any():
        failures.append(f"players share a Madden id: {sorted(ids.loc[ids['madden_id'].duplicated(), 'madden_id'].astype(str))[:5]}")
    if dataset.duplicated(['season', 'player_id']).any():
        failures.append(f"{dataset.duplicated(['season', 'player_id']).sum()} repeated season and player id rows")
    real = dataset[dataset['rating_source'] == 'madden'].groupby('season').size()
    for season in sorted(dataset['season'].unique()):
        if season >= FLOOR_FROM_SEASON and real.get(season, 0) < MIN_REAL_RATINGS:
            failures.append(f'{season} has {real.get(season, 0)} real ratings, under {MIN_REAL_RATINGS}')
    started = games.loc[pd.to_datetime(games['gameday']).dt.date < today, 'season']
    if not started.empty and started.max() not in set(dataset['season']):
        failures.append(f'the {started.max()} season has started and is missing')
    if failures:
        raise ValueError('Nothing saved. ' + '; '.join(failures))
