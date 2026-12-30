import pandas as pd
import pytest

from src.extracts.approximate_value import TEAMS, read_approximate_value

def test_missing_and_all_zero_files_read_as_empty(tmp_path):
    assert read_approximate_value(2030, tmp_path).empty
    pd.DataFrame({'player_id': ['a', 'b'], 'approximate_value': [0, 0]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path).empty


def test_a_traded_player_is_one_row(tmp_path):
    pd.DataFrame({'player_id': ['a', 'a'], 'approximate_value': [2, 3]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path)['approximate_value'].tolist() == [5]

