"""Collect last season once, separately from the daily ratings refresh."""
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from src.extracts.approximate_value import AV_DIR, TEAMS, clean_rows
from src.extracts.pfr import get_approximate_values


def run(today, folder, fetch):
    if today.month < 3:
        raise ValueError('Wait until March for a completed season')
    season = today.year - 1
    output = folder / f'{season}.csv'
    if output.exists():
        print(f'{output.name} exists. No requests made.')
        return
    rows = clean_rows(fetch([season])[season], season, strict=True)
    teams = rows.groupby('team')
    # The smallest team in the 2000-24 files had 50 players.
    if set(teams.groups) != set(TEAMS) or teams.size().min() < 50 or teams.approximate_value.max().min() <= 0:
        raise ValueError('Missing or incomplete team roster. Nothing saved.')
    with TemporaryDirectory(dir=folder) as tmp:
        staged = Path(tmp) / output.name
        rows.to_csv(staged, index=False)
        staged.replace(output)
    print(f'{season}: saved {len(rows)} team stints across {len(teams)} teams')


if __name__ == '__main__':
    run(date.today(), AV_DIR, get_approximate_values)
