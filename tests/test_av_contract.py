from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest
from src.extracts.approximate_value import TEAMS, read_approximate_value


def season_file(folder, second_team, second_value):
    rows = [('ExamPl00', 'KC', 2025, 'Example Player', 14),
            ('ExamPl00', second_team, 2025, 'Example Player', second_value)]
    columns = ['player_id', 'team', 'season', 'name', 'approximate_value']
    pd.DataFrame(rows, columns=columns).to_csv(folder / '2025.csv', index=False)


@pytest.mark.parametrize('team,value,expected', [('KC', 14, 14), ('BUF', 2, 16)])
def test_same_person_duplicate_or_trade(tmp_path, team, value, expected):
    season_file(tmp_path, team, value)
    result = read_approximate_value(2025, av_dir=tmp_path)
    assert result['player_id'].tolist() == ['ExamPl00']
    assert result['approximate_value'].tolist() == [expected]


def test_conflicting_values_are_not_added(tmp_path):
    season_file(tmp_path, 'KC', 13)
    with pytest.warns(UserWarning, match='conflicting'):
        assert read_approximate_value(2025, av_dir=tmp_path).empty



def fixture(seasons):
    season, = seasons
    return {season: pd.DataFrame([
        (f'Exam{team}{n:02}', f'Player {team} {n}', team, season, n % 4)
        for team in TEAMS for n in range(60)
    ], columns=['player_id', 'name', 'team', 'season', 'approximate_value'])}


def test_annual_target_and_no_repeat(tmp_path):
    from raw_approximate_value_runner import run
    run(date(2027, 4, 1), tmp_path, fixture)
    path = tmp_path / '2026.csv'
    before = path.read_bytes()
    assert len(pd.read_csv(path)) == 32 * 60
    run(date(2027, 4, 2), tmp_path, lambda _: pytest.fail('duplicate request'))
    assert path.read_bytes() == before


@pytest.mark.parametrize('failure', ['team', 'short', 'empty', 'conflict', 'missing', 'season', 'network', 'identity'])
def test_rejected_season_never_publishes(tmp_path, failure):
    from raw_approximate_value_runner import run
    def fetch(seasons):
        if failure == 'network':
            raise RuntimeError('failed fetch')
        df = fixture(seasons)[2026]
        if failure == 'team':
            df = df.iloc[60:]
        if failure == 'short':
            df = df.iloc[45:]
        if failure == 'empty':
            df.loc[df.team == TEAMS[0], 'approximate_value'] = 0
        if failure == 'conflict':
            df = pd.concat([df, df.head(1).assign(approximate_value=12)])
        if failure == 'missing':
            df.loc[0, 'approximate_value'] = None
        if failure == 'season':
            df.loc[0, 'season'] = 2025
        if failure == 'identity':
            df.loc[0, 'player_id'] = 'not an id'
        return {2026: df}

    with pytest.raises((ValueError, RuntimeError)):
        run(date(2027, 4, 1), tmp_path, fetch)
    assert not list(tmp_path.iterdir())


def test_paths_and_missing_values(tmp_path):
    season_file(tmp_path, 'BUF', 2)
    path = tmp_path / '2025.csv'
    df = pd.read_csv(path)
    df['player_id'] = ['/players/E/ExamPl00.htm', 'E/ExamPl00']
    df.to_csv(path, index=False)
    assert read_approximate_value(2025, tmp_path).to_dict('records') == [
        {'player_id': 'ExamPl00', 'approximate_value': 16}]


def test_no_requests_before_march(tmp_path):
    from raw_approximate_value_runner import run
    with pytest.raises(ValueError):
        run(date(2027, 2, 1), tmp_path, lambda _: pytest.fail('too early'))


def test_reader_rejects_empty_page(monkeypatch):
    from src.extracts import pfr
    monkeypatch.setattr(pfr, 'Firecrawl', lambda **kwargs: SimpleNamespace(
        scrape=lambda *args, **options: SimpleNamespace(json={'players': []})))
    with pytest.raises(ValueError):
        pfr.get_approximate_values([2026], api_key='test')
