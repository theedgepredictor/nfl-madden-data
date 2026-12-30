import datetime
import hashlib
import shutil

import pandas as pd
import pytest

import madden_runner
from src.checks import check_dataset

GAMES = pd.DataFrame({'season': [2025, 2026], 'gameday': ['2025-09-04', '2026-09-09']})
TODAY = datetime.date(2025, 10, 1)


def good():
    ids = [f'p{i}' for i in range(1800)]
    return pd.DataFrame({'season': 2025, 'player_id': ids, 'madden_id': ids, 'overallrating': 70,
                         'rating_source': 'madden'})


def test_good_data_passes():
    check_dataset(good(), GAMES, good(), TODAY)


@pytest.mark.parametrize('breaks, message', [
    (lambda d: d.assign(overallrating=d['overallrating'].where(d.index > 0)), 'no rating'),
    (lambda d: d.assign(overallrating=100), 'outside 0-99'),
    (lambda d: d.assign(madden_id=d['madden_id'].where(d.index > 0, 'p1')), 'share a Madden id'),
    (lambda d: pd.concat([d, d.head(1)]), 'repeated season'),
    (lambda d: d.iloc[1:], 'real ratings'),
    (lambda d: d.iloc[1:], '1 rostered players are left out'),
    (lambda d: d.assign(season=2024), '2025 season has started'),
])
def test_each_failure_is_named(breaks, message):
    with pytest.raises(ValueError, match=message):
        check_dataset(breaks(good()), GAMES, good(), TODAY)


def test_season_is_not_expected_on_the_day_of_its_first_game():
    check_dataset(good(), GAMES, good(), datetime.date(2026, 9, 9))


@pytest.mark.parametrize('breaks, message', [
    (lambda d: d.assign(overallrating=d['overallrating'].where(d.index > 0)), 'no rating'),
    (lambda d: d.assign(madden_id=d['madden_id'].iloc[0]), 'share a Madden id'),
    (lambda d: pd.concat([d, d.head(1)]), 'repeated season'),
    (lambda d: d.assign(rating_source='estimated'), 'real ratings'),
    (lambda d: d.iloc[1:], 'left out'),
])
def test_a_failed_check_leaves_the_saved_files_unchanged(tmp_path, monkeypatch, breaks, message):
    data = tmp_path / 'madden'
    shutil.copytree(madden_runner.DATA_DIR, data)
    state = lambda: {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in data.rglob('*') if p.is_file()}
    before = state()

    def build(seasons):
        stage = madden_runner.estimator.MADDEN_DIR
        path = stage / 'dataset' / '2025.parquet'
        breaks(pd.read_parquet(path)).to_parquet(path, index=False)
        (stage / 'processed' / '2025.csv').write_bytes((stage / 'processed' / '2025.csv').read_bytes() + b'\n')

    monkeypatch.setattr(madden_runner, 'load_games', lambda: GAMES)
    monkeypatch.setattr(madden_runner, 'build', build)
    with pytest.raises(ValueError, match=message):
        madden_runner.madden_runner([2025], data)
    assert state() == before
