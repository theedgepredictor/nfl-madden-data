"""PFR team stints and player-season totals. Missing AV is distinct from zero."""
import warnings
from pathlib import Path

import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor


AV_DIR = Path(__file__).resolve().parents[2] / 'data' / 'pfr' / 'approximate_value'
NFLVERSE = 'https://github.com/nflverse/nflverse-data/releases/download'
TEAMS = ['kan', 'jax', 'car', 'rav', 'buf', 'min', 'det', 'atl', 'nwe', 'was', 'cin', 'nor', 'sfo', 'ram', 'nyg',
         'den', 'cle', 'clt', 'oti', 'nyj', 'htx', 'tam', 'mia', 'pit', 'phi', 'gnb', 'chi', 'dal', 'crd', 'sdg',
         'sea', 'rai']

FIRST_WORKED_OUT_SEASON = 2025
TRAIN_FROM = 2012  # first season with snap counts

STATS = ['passing_yards', 'passing_tds', 'passing_interceptions', 'sacks_suffered', 'passing_epa', 'rushing_yards',
         'rushing_tds', 'rushing_epa', 'receptions', 'receiving_yards', 'receiving_tds', 'receiving_epa',
         'def_tackles_solo', 'def_tackle_assists', 'def_sacks', 'def_qb_hits', 'def_interceptions',
         'def_pass_defended', 'def_tackles_for_loss', 'def_fumbles_forced', 'def_tds', 'fg_made', 'fg_att', 'pat_made']
POSITIONS = ['QB', 'RB', 'WR', 'TE', 'OL', 'DL', 'LB', 'DB', 'K', 'P', 'LS']
POSITION_GROUPS = {'C': 'OL', 'G': 'OL', 'T': 'OL', 'OT': 'OL', 'OG': 'OL', 'DE': 'DL', 'DT': 'DL', 'NT': 'DL',
                   'OLB': 'LB', 'ILB': 'LB', 'MLB': 'LB', 'CB': 'DB', 'S': 'DB', 'FS': 'DB', 'SS': 'DB', 'FB': 'RB'}
# nflverse team codes to the Pro Football Reference codes the saved files use
PFR_TEAMS = {'ARI': 'crd', 'ATL': 'atl', 'BAL': 'rav', 'BUF': 'buf', 'CAR': 'car', 'CHI': 'chi', 'CIN': 'cin',
             'CLE': 'cle', 'DAL': 'dal', 'DEN': 'den', 'DET': 'det', 'GB': 'gnb', 'HOU': 'htx', 'IND': 'clt',
             'JAX': 'jax', 'KC': 'kan', 'LA': 'ram', 'LAC': 'sdg', 'LV': 'rai', 'MIA': 'mia', 'MIN': 'min',
             'NE': 'nwe', 'NO': 'nor', 'NYG': 'nyg', 'NYJ': 'nyj', 'PHI': 'phi', 'PIT': 'pit', 'SEA': 'sea',
             'SF': 'sfo', 'TB': 'tam', 'TEN': 'oti', 'WAS': 'was'}


def clean_rows(df, season, strict=False):
    """Count each team stint once. Exclude the whole player when a total is ambiguous."""
    rows = df[['player_id', 'name', 'team', 'season', 'approximate_value']].reset_index(drop=True)
    ids = rows.player_id.astype('string').str.strip()
    wrapped = ids.str.extract(r"^(?:/players/)?([A-Za-z])/([A-Za-z0-9.'_-]+[0-9]{2})(?:[.]htm)?$")
    same_letter = wrapped[0].str.upper().eq(wrapped[1].str[0].str.upper()).fillna(False)
    rows['player_id'] = ids.mask(same_letter, wrapped[1])
    av = pd.to_numeric(rows.approximate_value, errors='coerce')
    rows['approximate_value'] = av
    valid = (rows.player_id.str.fullmatch(r"[A-Za-z][A-Za-z0-9.'_-]{2,7}[0-9]{2}", na=False)
             & rows.season.eq(season) & rows.team.astype('string').str.fullmatch('[a-zA-Z]{2,3}', na=False)
             & rows.name.astype('string').str.strip().fillna('').ne('') & av.mod(1).eq(0))
    if not valid.all() and strict:
        raise ValueError(f'{season}: {(~valid).sum()} invalid AV rows')
    rows = rows.drop_duplicates()
    conflict = rows.duplicated(['player_id', 'team'], keep=False) | rows.groupby('player_id').name.transform('nunique').gt(1)
    if conflict.any() and strict:
        raise ValueError(f'{season}: conflicting AV rows')
    bad = rows.loc[conflict | ~valid.loc[rows.index], 'player_id']
    if len(bad):
        warnings.warn(f'{season}: excluding invalid or conflicting AV records for {bad.nunique(dropna=False)} IDs')
    return rows[~rows.player_id.isin(bad)]


def read_approximate_value(season, av_dir=AV_DIR):
    """Saved AV, one row per player. Empty when the file is missing or all zeros."""
    path = Path(av_dir) / f'{season}.csv'
    empty = pd.DataFrame(columns=['player_id', 'approximate_value'])
    if not path.exists():
        return empty
    df = pd.read_csv(path)
    if df['approximate_value'].fillna(0).eq(0).all():
        return empty
    # Firecrawl began in 2025. Older source files include legacy player IDs.
    if 'team' in df and season >= FIRST_WORKED_OUT_SEASON:
        df = clean_rows(df, season)
    return df.groupby('player_id', as_index=False)['approximate_value'].sum()


def load_games():
    return pd.read_parquet(f'{NFLVERSE}/schedules/games.parquet')

def season_is_complete(games, season):
    regular = games[(games['season'] == season) & (games['game_type'] == 'REG')]
    return len(regular) > 0 and regular['home_score'].notna().all()


def season_features(season, games, players):
    """One row per player who took a snap in the regular season, indexed by Pro Football Reference id."""
    g = games[(games['season'] == season) & (games['game_type'] == 'REG') & games['home_score'].notna()]
    columns = ['team', 'pf', 'pa']
    teams = pd.concat([g[['home_team', 'home_score', 'away_score']].set_axis(columns, axis=1),
                       g[['away_team', 'away_score', 'home_score']].set_axis(columns, axis=1)]).groupby('team').mean()

    snaps = pd.read_parquet(f'{NFLVERSE}/snap_counts/snap_counts_{season}.parquet')
    snaps = snaps[(snaps['game_type'] == 'REG') & snaps['pfr_player_id'].notna()].sort_values('week')
    snaps['started'] = ((snaps['offense_pct'] >= .5) | (snaps['defense_pct'] >= .5)).astype(int)
    rows = snaps.groupby('pfr_player_id').agg(
        name=('player', 'last'), team=('team', 'last'), position=('position', 'last'), games=('game_id', 'nunique'),
        starts=('started', 'sum'), offense=('offense_snaps', 'sum'), defense=('defense_snaps', 'sum'),
        special=('st_snaps', 'sum')).rename_axis('player_id').reset_index()
    rows = rows.merge(teams, left_on='team', right_index=True, how='left')

    ids = players[['pfr_id', 'gsis_id']].dropna().drop_duplicates('pfr_id')
    rows = rows.merge(ids, left_on='player_id', right_on='pfr_id', how='left')
    stats = pd.read_parquet(f'{NFLVERSE}/stats_player/stats_player_reg_{season}.parquet')
    stats = stats.drop_duplicates('player_id').rename(columns={'player_id': 'gsis_id'})
    stats = stats.reindex(columns=['gsis_id'] + STATS)
    rows = rows.merge(stats, on='gsis_id', how='left')
    rows[STATS] = rows[STATS].fillna(0)
    rows['season'] = season
    return rows


def _matrix(rows):
    x = rows[['games', 'starts', 'offense', 'defense', 'special', 'pf', 'pa'] + STATS].astype(float)
    group = rows['position'].replace(POSITION_GROUPS)
    for position in POSITIONS:
        x[f'is_{position}'] = (group == position).astype(float)
    return x


def train(seasons, games, players, av_dir=AV_DIR):
    frames = []
    for season in seasons:
        rows = season_features(season, games, players)
        av = read_approximate_value(season, av_dir).set_index('player_id')['approximate_value']
        rows['av'] = rows['player_id'].map(av)
        frames.append(rows[rows['av'].notna()])
    data = pd.concat(frames, ignore_index=True)
    model = HistGradientBoostingRegressor(max_iter=300, learning_rate=.05, min_samples_leaf=25, random_state=0)
    return model.fit(_matrix(data), data['av'].astype(float))


def predict(model, rows):
    return pd.Series(model.predict(_matrix(rows)), index=rows.index).clip(lower=0).round().astype(int)


def work_out_season(model, season, games, players, saved=None):
    """AV for one season, in the saved files' format plus a `source` column.
    Players already in `saved` who took no snap are kept, with 0."""
    rows = season_features(season, games, players)
    out = pd.DataFrame({'player_id': rows['player_id'], 'name': rows['name'],
                        'team': rows['team'].map(PFR_TEAMS).fillna(rows['team']), 'season': season,
                        'approximate_value': predict(model, rows)})
    if saved is not None:
        rest = saved[~saved['player_id'].isin(out['player_id'])]
        rest = rest[rest['player_id'].isna() | ~rest['player_id'].duplicated()].copy()
        rest['approximate_value'] = 0
        out = pd.concat([out, rest.reindex(columns=out.columns)], ignore_index=True)
    out['source'] = 'worked_out'
    return out


