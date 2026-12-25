"""The dataset: every rostered player with a rating, real where Madden has one and estimated where not.

A season uses only what was known by then, so adding a season never changes an earlier one.
"""
from pathlib import Path

import pandas as pd
from nfl_data_loader.schemas.players.madden import ARCHETYPE_POSITION_MAPPERS, MADDEN_ATTRIBUTE_MAP, RUN_STYLE_MAPPER

from src.transforms.madden_registry import read_processed_madden_data

MADDEN_DIR = Path(__file__).resolve().parents[2] / 'data' / 'madden'
FIRST_SEASON = 2001
ATTRIBUTES = [a for a in MADDEN_ATTRIBUTE_MAP if a != 'overallrating']
META = ['player_id', 'madden_id', 'pfr_id', 'fullname', 'high_pos_group', 'position_group', 'position', 'season', 'team',
        'last_season_av']
BUCKETS = ['position_group', 'experience_bucket', 'draft_bucket']
SMOOTHING = 5  # a small group is pulled towards its position's average by this many players


def read_madden_dataset(season):
    return pd.read_parquet(f'{MADDEN_DIR}/dataset/{season}.parquet')


def read_history(last_season):
    """Processed rows for every season up to `last_season`, with ratings as numbers."""
    df = pd.concat([read_processed_madden_data(s) for s in range(FIRST_SEASON, last_season + 1)], ignore_index=True)
    df['runningstyle'] = df['runningstyle'].map(RUN_STYLE_MAPPER).fillna(pd.to_numeric(df['runningstyle'], errors='coerce'))
    for group, codes in ARCHETYPE_POSITION_MAPPERS.items():
        rows = df['position_group'] == group
        df.loc[rows, 'archetype'] = df.loc[rows, 'archetype'].map(codes)
    for column in ['overallrating'] + ATTRIBUTES:
        df[column] = pd.to_numeric(df[column], errors='coerce').astype(float)
    df['position_group'] = df['position_group'].fillna('unknown')
    df['experience_bucket'] = pd.cut(pd.to_numeric(df['yearspro'], errors='coerce').fillna(0),
                                     [-100, 0, 1, 3, 6, 100], labels=False)
    df['draft_bucket'] = pd.to_numeric(df['draft_round'], errors='coerce').fillna(8)  # 8 is undrafted
    df['age_bucket'] = pd.cut(pd.to_numeric(df['age'], errors='coerce'), [0, 24, 27, 30, 33, 100], labels=False)
    return df.sort_values(['player_id', 'season'], ignore_index=True)


def _group_average(known, target, column):
    """Average of `column` for the same position, experience and draft round, else for the position."""
    position = target['position_group'].map(known.groupby('position_group')[column].mean())
    group = known.groupby(BUCKETS)[column].agg(['sum', 'count'])
    group = target[BUCKETS].join(group, on=BUCKETS).fillna({'sum': 0, 'count': 0})
    return (group['sum'] + SMOOTHING * position) / (group['count'] + SMOOTHING)


def estimate_season(history, season, real=None):
    """`season`'s rows with every rating filled, plus `rating_source` and `rating_method`.

    `real` overrides which rows count as rated (the hidden-ratings test blanks the season's own).
    """
    history = history[history['season'] <= season].copy()
    if real is not None:
        history.loc[history['season'] == season, ['overallrating'] + ATTRIBUTES] = real
    earlier = history[history['season'] < season]
    target = history[history['season'] == season].copy()
    known = history[history['overallrating'].notna()]
    rated = target['overallrating'].notna()

    # how much a rating usually moves from a player's previous rating, by age
    step = (known['overallrating'] - known.groupby('player_id')['overallrating'].shift()).groupby(known['age_bucket']).mean()
    last = earlier[earlier['overallrating'].notna()].drop_duplicates('player_id', keep='last').set_index('player_id')
    carried = target['player_id'].map(last['overallrating']) + target['age_bucket'].map(step).fillna(0)
    average = _group_average(known, target, 'overallrating').fillna(known['overallrating'].mean())

    target['rating_source'] = 'estimated'
    target.loc[rated, 'rating_source'] = 'madden'
    target['rating_method'] = 'group_average'
    target.loc[carried.notna(), 'rating_method'] = 'last_rating_plus_age'
    target.loc[rated, 'rating_method'] = 'madden'
    target['overallrating'] = target['overallrating'].fillna(carried).fillna(average).round().clip(0, 99)

    # other skills: the player's last value, else the group's
    for column in ATTRIBUTES:
        values = earlier[earlier[column].notna()].drop_duplicates('player_id', keep='last').set_index('player_id')[column]
        filled = target[column].fillna(target['player_id'].map(values))
        source = history[history[column].notna()]
        target[column] = filled.fillna(_group_average(source, target, column)).fillna(source[column].mean())
    return target


def fill_new_skills(df, later):
    """Madden added skills over the years: one no season so far has comes from the first later season that does."""
    for column in ATTRIBUTES:
        rows = df[column].isna()
        source = later[later[column].notna()]
        if rows.any() and not source.empty:
            source = source[source['season'] == source['season'].min()]
            df.loc[rows, column] = _group_average(source, df[rows], column).fillna(source[column].mean())
    return df


def make_dataset_madden(load_seasons):
    # every saved season, so a rebuild gives the same result whichever seasons are asked for
    history = read_history(max(int(p.stem) for p in Path(MADDEN_DIR, 'processed').glob('*.csv')))
    frames = {}
    for season in load_seasons:
        df = fill_new_skills(estimate_season(history, season), history)
        # names the skills Madden did not give this player, whether or not the overall rating is real
        missing = history.loc[df.index, ATTRIBUTES].isna() & df[ATTRIBUTES].notna()
        df['estimated_skills'] = [','.join(missing.columns[row]) for row in missing.to_numpy()]
        df[ATTRIBUTES] = df[ATTRIBUTES].round()
        for column in ['archetype', 'runningstyle']:
            df[column] = df[column].astype('Int64')
        frames[season] = df[META + list(MADDEN_ATTRIBUTE_MAP) + ['rating_source', 'rating_method', 'estimated_skills']].reset_index(drop=True)
    return frames
