import pandas as pd
from nfl_data_loader.schemas.players.position import HIGH_POSITION_MAPPER, POSITION_MAPPER
from nfl_data_loader.utils.formatters.reformat_team_name import team_id_repl

URL = 'https://github.com/nflverse/nflverse-data/releases/download/rosters/roster_{season}.parquet'


def load_roster(season):
    """One row per rostered player for a season.

    Read from nflverse directly: the loader's collect_roster drops birth_date and every player without one.
    """
    df = pd.read_parquet(URL.format(season=season))
    df = df.rename(columns={'gsis_id': 'player_id', 'full_name': 'name'})
    df = team_id_repl(df)  # HST, SL and other old codes to the ones the ratings use
    # 2001 calls every specialist SPEC, and a few 2016 rows have no position
    df['position'] = df['position'].replace('SPEC', None).fillna(df['depth_chart_position'])
    df['position_group'] = df['position'].map(POSITION_MAPPER)
    df['high_pos_group'] = df['position_group'].map(HIGH_POSITION_MAPPER)
    identified = df['player_id'].fillna('') != ''
    if not identified.all():
        print(f"{season}: {(~identified).sum()} roster rows without a Player ID excluded from matching")
    return df[identified].drop_duplicates('player_id').reset_index(drop=True)
