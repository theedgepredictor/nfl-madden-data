import pandas as pd
from nfl_data_loader.schemas.players.position import HIGH_POSITION_MAPPER, POSITION_MAPPER

URL = 'https://github.com/nflverse/nflverse-data/releases/download/rosters/roster_{season}.parquet'


def load_roster(season):
    """One row per rostered player for a season.

    Read from nflverse directly: the loader's collect_roster drops birth_date and every player without one.
    """
    df = pd.read_parquet(URL.format(season=season))
    df = df.rename(columns={'gsis_id': 'player_id', 'full_name': 'name'})
    df['position_group'] = df['position'].map(POSITION_MAPPER)
    df['high_pos_group'] = df['position_group'].map(HIGH_POSITION_MAPPER)
    return df[df['player_id'].fillna('') != ''].drop_duplicates('player_id').reset_index(drop=True)
