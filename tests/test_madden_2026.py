import pandas as pd

from src.transforms.madden import make_stage_madden


def test_madden_27_columns_and_positions_are_read():
    stage = make_stage_madden([2026])[2026]
    assert len(stage) == 2362
    assert stage['team'].nunique() == 32
    assert stage['position_group'].notna().all()
    for column in ['overallrating', 'speed', 'midrouterunning', 'return', 'runblocking', 'birthdate', 'yearspro']:
        assert stage[column].notna().all(), column


def test_2026_is_rated_for_every_rostered_player():
    dataset = pd.read_parquet('data/madden/dataset/2026.parquet')
    processed = pd.read_csv('data/madden/processed/2026.csv', low_memory=False)
    assert set(processed['player_id']) == set(dataset['player_id'])
    assert dataset['overallrating'].notna().all()
    assert (dataset['rating_source'] == 'madden').sum() >= 1800
