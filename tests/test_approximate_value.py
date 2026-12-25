import pandas as pd

from src.extracts.approximate_value import (NFLVERSE, TRAIN_FROM, load_games, predict, read_approximate_value,
                                            season_features, season_is_complete, train)


def test_missing_and_all_zero_files_read_as_empty(tmp_path):
    assert read_approximate_value(2030, tmp_path).empty
    pd.DataFrame({'player_id': ['a', 'b'], 'approximate_value': [0, 0]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path).empty


def test_a_traded_player_is_one_row(tmp_path):
    pd.DataFrame({'player_id': ['a', 'a'], 'approximate_value': [2, 3]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path)['approximate_value'].tolist() == [5]


def test_season_is_complete_only_when_every_regular_game_has_a_score():
    games = pd.DataFrame({'season': [1, 1, 2], 'game_type': ['REG', 'REG', 'REG'], 'home_score': [3, None, 7]})
    assert not season_is_complete(games, 1)
    assert season_is_complete(games, 2)
    assert not season_is_complete(games, 3)


def test_trained_on_earlier_seasons_misses_2024_by_at_most_0_8():
    games = load_games()
    players = pd.read_parquet(f'{NFLVERSE}/players/players.parquet', columns=['gsis_id', 'pfr_id'])
    model = train(range(TRAIN_FROM, 2024), games, players)
    rows = season_features(2024, games, players)
    real = rows['player_id'].map(read_approximate_value(2024).set_index('player_id')['approximate_value'])
    miss = (predict(model, rows) - real).abs()[real.notna()]
    print(len(miss), miss.mean())
    assert len(miss) > 1800
    assert miss.mean() <= 0.8
