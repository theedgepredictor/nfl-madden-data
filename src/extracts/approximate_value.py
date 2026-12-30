"""Approximate value (AV): Pro Football Reference's values. That site blocks bots, so roster pages are saved
by hand in a browser and read from disk here."""
import re
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup

AV_DIR = Path(__file__).resolve().parents[2] / 'data' / 'pfr' / 'approximate_value'
NFLVERSE = 'https://github.com/nflverse/nflverse-data/releases/download'
TEAMS = ['kan', 'jax', 'car', 'rav', 'buf', 'min', 'det', 'atl', 'nwe', 'was', 'cin', 'nor', 'sfo', 'ram', 'nyg',
         'den', 'cle', 'clt', 'oti', 'nyj', 'htx', 'tam', 'mia', 'pit', 'phi', 'gnb', 'chi', 'dal', 'crd', 'sdg',
         'sea', 'rai']


def read_approximate_value(season, av_dir=AV_DIR):
    """Saved AV, one row per player. Empty when the file is missing or all zeros."""
    path = Path(av_dir) / f'{season}.csv'
    empty = pd.DataFrame(columns=['player_id', 'approximate_value'])
    if not path.exists():
        return empty
    df = pd.read_csv(path)
    if df['approximate_value'].fillna(0).eq(0).all():
        return empty
    return df.groupby('player_id', as_index=False)['approximate_value'].sum()


def load_games():
    return pd.read_parquet(f'{NFLVERSE}/schedules/games.parquet')


def parse_roster(html):
    """Season, team and player rows of one saved roster page, whatever the file is called."""
    # the site ships the table inside an HTML comment
    soup = BeautifulSoup(html.replace('<!--', '').replace('-->', ''), 'html.parser')
    canonical = soup.find('link', rel='canonical')
    found = re.search(r'/teams/(\w+)/(\d{4})_roster\.htm', canonical.get('href', '') if canonical else '')
    table = soup.find('table', id='roster')
    if not found or table is None:
        raise ValueError('not a saved team roster page')
    team, season = found.group(1), int(found.group(2))
    rows = []
    for tr in table.find_all('tr'):
        player = tr.find('td', {'data-stat': 'player'})
        if player is None:
            continue
        link = player.find('a')
        name = player.get_text(strip=True)
        if link is None and name == 'Team Total':
            continue
        av = tr.find('td', {'data-stat': 'av'})
        if av is None:
            raise ValueError(f'no AV column for {team} {season}')
        rows.append({'player_id': link['href'].split('/')[-1].replace('.htm', '') if link else None, 'name': name,
                     'team': team, 'season': season, 'approximate_value': int(av.get_text(strip=True) or 0)})
    if not rows:
        raise ValueError(f'no players for {team} {season}')
    return season, team, rows


def read_roster_pages(folder):
    """One frame per season from a folder of saved pages. Every season needs all 32 teams."""
    seasons = {}
    for path in sorted(Path(folder).glob('*.htm*')):
        try:
            season, team, rows = parse_roster(path.read_text(encoding='utf-8'))
        except ValueError as error:
            raise ValueError(f'{path.name}: {error}') from error
        seasons.setdefault(season, {})[team] = rows
    if not seasons:
        raise ValueError(f'no saved pages in {folder}')
    frames = {}
    for season, teams in seasons.items():
        missing = [t for t in TEAMS if t not in teams]
        if missing:
            raise ValueError(f'{season} is missing {", ".join(missing)}')
        frames[season] = pd.DataFrame([row for team in TEAMS for row in teams[team]])
    return frames
