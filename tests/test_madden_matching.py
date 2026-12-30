import pandas as pd
import pytest

from src.transforms import madden_registry
from src.transforms.madden_registry import match_season

COLUMNS = ['season', 'fullname', 'team', 'position', 'jerseynumber', 'yearspro', 'age', 'birthdate']


def ratings(*rows):
    return pd.DataFrame(rows, columns=COLUMNS)


def roster(*rows):
    return pd.DataFrame(rows, columns=['player_id'] + COLUMNS)


def matches(ratings, roster, manual=None):
    matched, unsure = match_season(ratings, roster, manual)
    return matched.to_dict(), unsure


def test_two_byron_youngs_get_their_own_ratings_even_with_no_birthdate():
    players = roster(['LB', 2023, 'Byron Young', 'LAR', 'LB', 0, 0, 25, '1998-03-13'],
                     ['DT', 2023, 'Byron Young', 'LV', 'DL', 93, 0, 22, '2000-11-10'])
    assert matches(ratings([2023, 'Byron Young', 'LV', 'DT', 93, 0, 22, None],
                           [2023, 'Byron Young', 'LAR', 'LOLB', 0, 0, 25, None]), players)[0] == {0: 'DT', 1: 'LB'}


def test_nickname_suffix_and_trailing_spaces():
    players = roster(['a', 2019, 'Mike Jackson', 'DET', 'DB', 28, 0, 22, '1997-01-10'],
                     ['b', 2009, 'Justin Hartwig', 'PIT', 'C', 64, 7, 30, '1978-11-21'],
                     ['c', 2022, 'Ahmad Gardner', 'NYJ', 'DB', 1, 0, 22, '2000-08-31'])
    assert matches(ratings([2019, 'Michael Jackson Sr', 'DAL', 'CB', 33, 0, 22, '1997-01-10'],
                           [2009, 'Justin Hartwig\xa0 ', 'PIT', 'C', None, None, 30, None],
                           [2022, 'Sauce Gardner', 'NYJ', 'CB', 1, 0, 22, None]), players)[0] == {0: 'a', 1: 'b', 2: 'c'}


def test_traded_player_keeps_his_rating():
    players = roster(['a', 2021, 'Stephon Gilmore', 'CAR', 'DB', 9, 9, 30, '1990-09-19'])
    assert matches(ratings([2021, 'Stephon Gilmore', 'NE', 'CB', 24, 9, 30, None]), players)[0] == {0: 'a'}


def test_unsure_pairs_are_listed_not_guessed():
    players = roster(['a', 2011, 'Jason Williams', 'CAR', 'OLB', 54, 2, 25, '1986-04-23'],
                     ['b', 2010, 'Mike Williams', 'SEA', 'WR', 17, 5, 26, '1984-01-04'])
    matched, unsure = matches(ratings([2011, 'Jason Williams', 'CAR', 'LOLB', None, None, None, None],
                                      [2011, 'Jason Williams', 'CAR', 'LOLB', None, None, None, None],
                                      [2010, 'Mike Williams', 'WAS', 'RG', 73, 8, 30, '1980-01-11']), players)
    assert matched == {}
    assert list(zip(unsure['rating'], unsure['player_id'])) == [(0, 'a'), (1, 'a'), (2, 'b')]


def test_manual_match_applies_to_its_season_only():
    players = roster(['a', 2003, 'Domanick Williams', 'HOU', 'RB', 37, 0, 22, '1980-10-01'])
    rated = ratings([2003, 'Domanick Davis', 'HOU', 'HB', None, None, None, None])
    manual = pd.DataFrame({'season': [2004], 'fullname': ['Domanick Davis'], 'player_id': ['a']})
    assert matches(rated, players, manual)[0] == {}
    assert matches(rated, players, manual.assign(season=None))[0] == {0: 'a'}


def test_no_results_and_a_new_season_do_not_fail(monkeypatch, tmp_path):
    rated = ratings([2030, 'Nobody Here', 'FREEAGENT', 'QB', None, None, None, None])
    players = roster(['a', 2030, 'Someone Else', 'SEA', 'C', 60, 0, 22, '2008-01-01'])
    matched, unsure = matches(rated, players)
    assert matched == {} and unsure.empty

    stage = rated.reindex(columns=madden_registry.MISSED_COLUMNS)
    nflverse = pd.DataFrame({'player_id': ['a'], 'season': [2030], 'name': ['Someone Else'], 'team': ['SEA'],
                             'position': ['C'], 'position_group': ['o_line'], 'high_pos_group': ['off'],
                             'jersey_number': [60], 'years_exp': [0], 'birth_date': ['2008-01-01'], 'pfr_id': [None]})
    static = pd.DataFrame(index=pd.Index([], name='player_id'), dtype=float,
                          columns=madden_registry.STATIC_COLUMNS + ['name', 'pfr_id', 'birth_date', 'position',
                                                                   'madden_id'])
    (tmp_path / 'missed').mkdir()
    monkeypatch.setattr(madden_registry, 'MADDEN_DIR', tmp_path)
    monkeypatch.setattr(madden_registry, 'load_players', lambda: static)
    monkeypatch.setattr(madden_registry, 'read_manual_matches', lambda: None)
    monkeypatch.setattr(madden_registry, 'read_stage_madden_data', lambda season: stage)
    monkeypatch.setattr(madden_registry, 'load_roster', lambda season: nflverse)
    frame = madden_registry.make_processed_madden([2030])[2030]
    assert frame['overallrating'].isna().tolist() == [True]
    assert frame['age'].tolist() == [22]

    # A player lost before estimation would also be missing from the processed coverage check.
    source = pd.concat([nflverse, nflverse.assign(player_id='b')], ignore_index=True)
    monkeypatch.setattr(madden_registry, 'load_roster', lambda season: source)
    prepare = madden_registry.prepare_roster
    monkeypatch.setattr(madden_registry, 'prepare_roster', lambda *args: prepare(*args).head(1).copy())
    with pytest.raises(ValueError, match='2030.*1 rostered player'):
        madden_registry.make_processed_madden([2030])


def test_committed_files_have_one_row_per_player_and_one_player_per_madden_id():
    frames = pd.concat([madden_registry.read_processed_madden_data(season) for season in range(2001, 2026)])
    assert not frames.duplicated(['season', 'player_id']).any()
    assert frames.groupby('madden_id')['player_id'].nunique().max() == 1
    assert frames.groupby('player_id')['madden_id'].nunique().max() == 1
    assert frames[['madden_id', 'yearspro']].notna().all().all()
    assert frames['position_group'].isna().sum() == 8  # nflverse has no position for these 2016 players
    youngs = frames[(frames['fullname'] == 'Byron Young') & (frames['season'] == 2023)]
    assert youngs['madden_id'].nunique() == youngs['player_id'].nunique() == 2


def test_a_hand_row_with_no_player_blocks_a_wrong_match():
    ratings = pd.read_csv('data/madden/stage/2008.csv')
    ratings = ratings[ratings['fullname'] == 'Jeremi Johnson'].reset_index(drop=True)
    processed = pd.read_csv('data/madden/processed/2008.csv', low_memory=False)
    assert len(ratings) == 1
    assert processed.loc[processed['fullname'] == 'James Johnson', 'overallrating'].ne(87).all()
