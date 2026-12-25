import pandas as pd

from src.modeling.estimator import ATTRIBUTES, estimate_season, make_dataset_madden, read_history

SEASONS = range(2016, 2026)


def test_hidden_ratings_are_missed_by_at_most_3_5_points():
    history = read_history(SEASONS[-1])
    misses = []
    for season in SEASONS:
        truth = history.loc[history['season'] == season].set_index('player_id')['overallrating']
        guess = estimate_season(history, season, real=float('nan')).set_index('player_id')['overallrating']
        misses.append((guess - truth).abs().dropna())
    misses = pd.concat(misses)
    print(len(misses), misses.mean())
    assert len(misses) > 20000
    assert misses.mean() <= 3.5


def test_every_rostered_player_is_rated_and_says_how():
    frames = make_dataset_madden([2003, 2025])
    for season, df in frames.items():
        processed = pd.read_csv(f'data/madden/processed/{season}.csv', low_memory=False)
        assert len(df) == len(processed)
        assert df['overallrating'].notna().all()
        assert not df[ATTRIBUTES].isna().any().any()
        assert set(df['rating_source']) == {'madden', 'estimated'}
        given = processed.set_index('player_id')['speed']
        marked = df.set_index('player_id')['estimated_skills'].str.split(',').apply(lambda names: 'speed' in names)
        assert marked.sort_index().equals(given.isna().sort_index().rename(marked.name))
        assert set(df['rating_method']) <= {'madden', 'last_rating_plus_age', 'group_average'}
        real = processed.set_index('player_id')['overallrating'].dropna()
        kept = df[df['rating_source'] == 'madden'].set_index('player_id')['overallrating']
        assert kept.sort_index().equals(real.astype(float).sort_index())


def test_a_later_season_does_not_change_an_earlier_one():
    pd.testing.assert_frame_equal(make_dataset_madden([2020])[2020], make_dataset_madden([2020, 2025])[2020])
