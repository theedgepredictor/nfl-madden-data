"""Give every rostered nflverse player his Madden rating for the season, matched one to one."""
from pathlib import Path

import numpy as np
import pandas as pd
from nfl_data_loader.schemas.players.madden import MADDEN_ATTRIBUTE_MAP
from nfl_data_loader.schemas.players.position import HIGH_POSITION_MAPPER, POSITION_MAPPER
from nfl_data_loader.workflows.transforms.players.player import get_static_players, apply_rookie_av
from rapidfuzz import fuzz

from src.extracts.approximate_value import NFLVERSE, read_approximate_value
from src.extracts.rosters import load_roster
from src.transforms.madden import read_stage_madden_data

NFL_SEASON_OPENERS = {
    2000: "2000-09-03", 2001: "2001-09-09", 2002: "2002-09-05", 2003: "2003-09-04",
    2004: "2004-09-09", 2005: "2005-09-08", 2006: "2006-09-07", 2007: "2007-09-06",
    2008: "2008-09-04", 2009: "2009-09-10", 2010: "2010-09-09", 2011: "2011-09-08",
    2012: "2012-09-05", 2013: "2013-09-05", 2014: "2014-09-04", 2015: "2015-09-10",
    2016: "2016-09-08", 2017: "2017-09-07", 2018: "2018-09-06", 2019: "2019-09-05",
    2020: "2020-09-10", 2021: "2021-09-09", 2022: "2022-09-08", 2023: "2023-09-07",
    2024: "2024-09-05", 2025: "2025-09-04", 2026: "2026-09-09",
}

MADDEN_DIR = Path(__file__).resolve().parents[2] / "data" / "madden"
RATINGS = list(MADDEN_ATTRIBUTE_MAP)
MISSED_COLUMNS = ['madden_id', 'season', 'fullname', 'team', 'high_pos_group', 'position_group', 'position',
                  'jerseynumber', 'yearspro', 'age', 'birthdate'] + RATINGS
STATIC_COLUMNS = ['height', 'weight', 'headshot', 'college_name', 'college_conference', 'rookie_season', 'draft_year',
                  'draft_round', 'draft_pick', 'draft_team', 'forty', 'bench', 'vertical', 'broad_jump', 'cone',
                  'shuttle']

# Strongest evidence first. A step only takes pairs where the rating and the player have no other candidate in it.
MATCH_STEPS = [
    ['same_name', 'same_birthdate'],
    ['same_name', 'same_age', 'same_team'],
    ['same_name', 'same_team', 'same_jersey'],
    ['same_name', 'same_team', 'same_side'],
    ['same_name', 'same_age', 'same_side'],
    ['same_name', 'same_jersey', 'same_side'],
    ['same_name', 'same_experience', 'same_side'],
    ['same_name', 'same_team'],
    ['same_name', 'same_group'],
    ['close_name', 'same_birthdate'],
    ['same_birthdate', 'same_team', 'same_jersey'],
    ['close_name', 'same_team', 'same_jersey', 'same_side'],
    ['close_name', 'same_age', 'same_team', 'same_group'],
    ['close_name', 'same_experience', 'same_team', 'same_group'],
    ['close_name', 'same_team', 'same_group'],
    ['unnamed_rookie', 'same_team', 'same_jersey', 'same_group'],
    ['same_last_name', 'same_birthdate', 'same_group'],
    ['same_last_name', 'same_age', 'same_team', 'same_jersey', 'same_group'],
]


def read_processed_madden_data(year):
    return pd.read_csv(f'{MADDEN_DIR}/processed/{year}.csv')


def read_missed_madden_data():
    return pd.read_csv(f'{MADDEN_DIR}/missed/missed.csv')


def read_manual_matches():
    """Reviewed by hand: the player behind a Madden name, for one season or, with season blank, for every season.

    A blank player_id means the name is nobody on that roster and must not be matched.
    """
    return pd.read_csv(f'{MADDEN_DIR}/manual_matches.csv')


def _age_on_season_start(birthdate: pd.Timestamp, season: int):
    if pd.isna(birthdate):
        return pd.NA
    start = pd.to_datetime(NFL_SEASON_OPENERS.get(season, f'{season}-09-05'))
    return int((start - birthdate.normalize()).days // 365)


def clean_name(names):
    """Lower-case words with no accents, punctuation or Jr/Sr/II-V."""
    names = names.str.normalize('NFKD').str.encode('ascii', 'ignore').str.decode('ascii').str.lower()
    names = names.str.replace(r"[.'`]", '', regex=True).str.replace(r'[^a-z]+', ' ', regex=True)
    return names.str.replace(r'\b(jr|sr|ii|iii|iv|v)\s*$', '', regex=True).str.strip()


def _evidence(df, name, prefix):
    names = clean_name(df[name])
    # the stage files' position_group follows an older map, so both sides are mapped here
    group = df['position'].map(POSITION_MAPPER)
    return pd.DataFrame({
        f'{prefix}_name': names.str.replace(' ', ''),
        f'{prefix}_first': names.str.split().str[0].fillna(''),
        'last': names.str.split().str[-1],
        'birthdate': pd.to_datetime(df['birthdate'], errors='coerce', format='mixed'),
        'team': df['team'],
        # 2003 and 2004 print unlicensed rookies as "LT #79"
        'jersey': pd.to_numeric(df['jerseynumber'], errors='coerce').astype(float).fillna(
            df[name].str.extract(r'#(\d+)')[0].astype(float)),
        f'{prefix}_unnamed': df[name].str.contains('#', na=False),
        'age': pd.to_numeric(df['age'], errors='coerce').astype(float),
        'experience': pd.to_numeric(df['yearspro'], errors='coerce').astype(float),
        'group': group,
        'side': group.map(HIGH_POSITION_MAPPER),
    })


def candidate_pairs(ratings, roster):
    """Every rating and player that share a name, last name, birth date or team and jersey, with what agrees."""
    left = _evidence(ratings, 'fullname', 'rating').rename_axis('rating').reset_index()
    right = _evidence(roster, 'fullname', 'player').assign(player_id=roster['player_id'])
    left['name'], right['name'] = left['rating_name'], right['player_name']
    pairs = pd.concat([left[left[keys].notna().all(axis=1)][['rating'] + keys].merge(right[['player_id'] + keys], on=keys)
                       for keys in (['name'], ['last'], ['birthdate'], ['team', 'jersey'], ['team', 'group'])])
    pairs = pairs[['rating', 'player_id']].drop_duplicates()
    pairs = pairs.merge(left, on='rating').merge(right, on='player_id', suffixes=('', '_nfl')).reset_index(drop=True)

    pairs['same_name'] = pairs['name'] == pairs['name_nfl']
    pairs['same_last_name'] = pairs['last'] == pairs['last_nfl']
    similar = np.array([fuzz.ratio(a, b) >= 85 for a, b in zip(pairs['name'], pairs['name_nfl'])], dtype=bool)
    pairs['close_name'] = similar | (pairs['same_last_name'] & (pairs['rating_first'].str[:1] == pairs['player_first'].str[:1]))
    pairs['unnamed_rookie'] = pairs['rating_unnamed'] & (pairs['experience_nfl'] == 0)
    birth_gap = (pairs['birthdate'] - pairs['birthdate_nfl']).dt.days.abs()
    age_gap = (pairs['age'] - pairs['age_nfl']).abs()
    experience_gap = (pairs['experience'] - pairs['experience_nfl']).abs()
    pairs['same_birthdate'] = birth_gap == 0
    pairs['same_age'] = age_gap <= 1
    pairs['same_experience'] = experience_gap <= 1
    pairs['same_team'] = pairs['team'] == pairs['team_nfl']
    pairs['same_jersey'] = pairs['jersey'] == pairs['jersey_nfl']
    pairs['same_group'] = pairs['group'] == pairs['group_nfl']
    pairs['same_side'] = pairs['side'] == pairs['side_nfl']
    # Madden's own birth dates and years played are sometimes wrong, so one bad value does not outweigh name and team
    far_apart = (birth_gap > 400) | (age_gap > 2) | (experience_gap > 3)
    pairs['clash'] = (far_apart & ~pairs['same_birthdate'] & ~pairs['same_age']
                      & ~(pairs['same_name'] & pairs['same_team']))
    return pairs


def _only_choice(hits):
    """player_id by rating, keeping pairs where neither side has a second candidate."""
    hits = hits[~hits['rating'].duplicated(keep=False) & ~hits['player_id'].duplicated(keep=False)]
    return hits.set_index('rating')['player_id']


def match_season(ratings, roster, manual=None):
    """Match one season's ratings to its roster, one to one.

    Returns player_id by rating index, and the pairs too unsure to take.
    """
    matched = pd.Series(dtype=object)
    nobody = []
    if manual is not None:
        names = pd.DataFrame({'rating': ratings.index, 'name': clean_name(ratings['fullname']), 'season': ratings['season']})
        hand = names.merge(manual[['season', 'fullname', 'player_id']].assign(name=clean_name(manual['fullname'])),
                           on='name', suffixes=('', '_manual'))
        hand = hand[hand['season_manual'].isna() | (hand['season_manual'] == hand['season'])]
        hand = hand[hand['player_id'].isna() | hand['player_id'].isin(roster['player_id'])].drop_duplicates(['rating', 'player_id'])
        nobody = hand.loc[hand['player_id'].isna(), 'rating']
        matched = _only_choice(hand[hand['player_id'].notna()])
    pairs = candidate_pairs(ratings, roster)
    pairs = pairs[~pairs['rating'].isin(nobody)]

    def still_open(rows):
        return rows[~rows['rating'].isin(matched.index) & ~rows['player_id'].isin(matched)]

    for step in MATCH_STEPS:
        hits = still_open(pairs[pairs[step].all(axis=1) & ~pairs['clash']])
        matched = pd.concat([matched, _only_choice(hits)])

    signs = ['same_birthdate', 'same_age', 'same_team', 'same_jersey', 'same_experience', 'same_group']
    unsure = still_open(pairs)
    agree = unsure[signs].sum(axis=1)
    unsure = unsure[unsure['same_name'] | (unsure['close_name'] & (agree >= 2))
                    | (unsure['same_last_name'] & unsure['same_team'] & unsure['same_group'])]
    unsure = pd.DataFrame({
        'rating': unsure['rating'], 'player_id': unsure['player_id'],
        'agrees_on': [', '.join(s[5:] for s in ['same_name'] + signs if row[s]) for _, row in unsure.iterrows()],
        'clash': unsure['clash']})
    return matched, unsure


def load_players():
    """One row per player with what does not change by season. get_static_players leaves some players and draft picks out."""
    players = get_static_players().drop_duplicates('player_id').set_index('player_id')
    every = pd.read_parquet(f'{NFLVERSE}/players/players.parquet').rename(
        columns={'gsis_id': 'player_id', 'display_name': 'name'})
    every = every[every['player_id'].notna()].drop_duplicates('player_id').set_index('player_id')
    players = players.combine_first(every.reindex(columns=players.columns))
    players['position'] = every['position'].reindex(players.index)
    # built from the player, not a season's roster row, so it is the same every season
    born = pd.to_datetime(players['birth_date']).dt.strftime('%Y%m%d')
    madden_id = players['name'].str.upper().str.replace(' ', '') + '_' + born
    # the two Kevin Whites also share a birth date
    players['madden_id'] = madden_id.mask(madden_id.duplicated(keep=False), madden_id + '_' + players.index)
    return players


def prepare_roster(roster, players, season):
    """A season's roster in the processed columns, before ratings and approximate value."""
    df = roster.rename(columns={'name': 'fullname', 'jersey_number': 'jerseynumber', 'years_exp': 'yearspro'})
    df = df.drop(columns=[c for c in STATIC_COLUMNS if c in df.columns])
    df = df.join(players[STATIC_COLUMNS + ['name', 'pfr_id', 'birth_date', 'position', 'madden_id']], on='player_id', rsuffix='_player')
    df['fullname'] = df['fullname'].fillna(df['name'])
    df['pfr_id'] = df['pfr_id_player'].fillna(df['pfr_id'])
    birthdate = pd.to_datetime(df['birth_date'].fillna(df['birth_date_player']))
    df['birthdate'] = birthdate.dt.strftime('%Y-%m-%d')
    df['age'] = pd.array([_age_on_season_start(b, season) for b in birthdate], dtype='Int64')
    df['yearspro'] = df['yearspro'].fillna(season - df['rookie_season'])
    df['madden_id'] = df['madden_id'].fillna(df['fullname'].str.upper().str.replace(' ', '') + '_' + df['player_id'])
    df['position'] = df['position'].fillna(df['position_player'])
    df['position_group'] = df['position'].map(POSITION_MAPPER)
    df['high_pos_group'] = df['position_group'].map(HIGH_POSITION_MAPPER)
    return df


def add_last_season_av(df, season):
    df['is_rookie'] = (df['rookie_season'] == season) & (df['yearspro'] == 0)
    av = read_approximate_value(season - 1).set_index('player_id')['approximate_value']
    df['last_season_av'] = df['pfr_id'].map(av)
    rookies = df[df['is_rookie']].copy()
    if rookies.empty:
        return df
    rookies['draft_round'] = rookies['draft_round'].fillna(8)
    rookies['draft_pick'] = rookies['draft_pick'].fillna(rookies['draft_pick'].max() + 1)
    return pd.concat([df[~df['is_rookie']], rookies.apply(apply_rookie_av, axis=1)], ignore_index=True)


def make_processed_madden(load_seasons):
    players = load_players()
    manual = read_manual_matches()
    frames, missed, unsure = {}, [], []
    for season in load_seasons:
        ratings = read_stage_madden_data(season).drop_duplicates()
        nameless = ratings[ratings['fullname'].isna()]
        ratings = ratings[ratings['fullname'].notna()].reset_index(drop=True)
        roster = load_roster(season)
        df = prepare_roster(roster, players, season)
        matched, season_unsure = match_season(ratings, df, manual)
        print(f'{season}: {len(matched)} of {len(ratings)} ratings matched, {len(season_unsure)} unsure pairs')

        rated = ratings.loc[matched.index, RATINGS].assign(player_id=matched)
        df = add_last_season_av(df, season).merge(rated, on='player_id', how='left')
        frames[season] = df[['player_id', 'season', 'fullname', 'team', 'high_pos_group', 'position_group', 'position',
                             'jerseynumber', 'yearspro', 'birthdate', 'age', 'madden_id', 'pfr_id'] + STATIC_COLUMNS
                            + ['is_rookie', 'last_season_av'] + RATINGS].sort_values('player_id')
        missing = ~roster['player_id'].isin(frames[season]['player_id'])
        if missing.any():
            raise ValueError(f"Nothing saved. {season} lost {missing.sum()} rostered player(s) during processing")
        missed.append(pd.concat([ratings.drop(matched.index), nameless])[MISSED_COLUMNS])
        unsure.append(season_unsure.join(ratings.add_prefix('madden_'), on='rating').merge(df, on='player_id')[
            ['season', 'madden_fullname', 'madden_team', 'madden_position', 'madden_overallrating', 'player_id',
             'fullname', 'team', 'position', 'agrees_on', 'clash']])

    _replace_seasons(f'{MADDEN_DIR}/missed/missed.csv', pd.concat(missed), load_seasons)
    _replace_seasons(f'{MADDEN_DIR}/unsure_matches.csv', pd.concat(unsure), load_seasons)
    return frames


def _replace_seasons(path, rows, seasons):
    """Write `rows` over those seasons' rows in a list file, keeping every other season's."""
    if Path(path).exists():
        old = pd.read_csv(path, dtype=str)  # as text, so kept rows are written back unchanged
        old = old[~old['season'].astype(int).isin(seasons)]
        rows = pd.concat([old, rows]).sort_values('season', key=lambda s: s.astype(int), kind='stable')
    rows.to_csv(path, index=False)
