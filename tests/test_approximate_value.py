import pandas as pd
import pytest

from src.extracts.approximate_value import TEAMS, read_approximate_value, read_roster_pages

PAGE = """<html><head><link rel="canonical" href="https://www.pro-football-reference.com/teams/{team}/2025_roster.htm">
</head><body><!--
<table id="roster"><thead><tr><th>Player</th><th>AV</th></tr></thead><tbody>
<tr><td data-stat="player"><a href="/players/A/AdamIs01.htm">Isaac Adams</a></td><td data-stat="av">7</td></tr>
<tr><td data-stat="player"><a href="/players/B/BlanJo00.htm">Jo Blank</a></td><td data-stat="av"></td></tr>
</tbody><tfoot><tr><td data-stat="player">Team Total</td><td data-stat="av">7</td></tr></tfoot></table>
--></body></html>"""


def test_missing_and_all_zero_files_read_as_empty(tmp_path):
    assert read_approximate_value(2030, tmp_path).empty
    pd.DataFrame({'player_id': ['a', 'b'], 'approximate_value': [0, 0]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path).empty


def test_a_traded_player_is_one_row(tmp_path):
    pd.DataFrame({'player_id': ['a', 'a'], 'approximate_value': [2, 3]}).to_csv(tmp_path / '2030.csv', index=False)
    assert read_approximate_value(2030, tmp_path)['approximate_value'].tolist() == [5]


def test_saved_pages_become_one_season(tmp_path):
    for i, team in enumerate(TEAMS):
        (tmp_path / f'page {i}.html').write_text(PAGE.format(team=team), encoding='utf-8')
    df = read_roster_pages(tmp_path)[2025]
    assert len(df) == 64
    assert df.iloc[0].to_dict() == {'player_id': 'AdamIs01', 'name': 'Isaac Adams', 'team': 'kan', 'season': 2025,
                                    'approximate_value': 7}
    assert df['approximate_value'].sum() == 7 * 32


def test_a_missing_team_or_a_wrong_page_stops_the_run(tmp_path):
    (tmp_path / 'kan.htm').write_text(PAGE.format(team='kan'), encoding='utf-8')
    with pytest.raises(ValueError, match='missing jax'):
        read_roster_pages(tmp_path)
    (tmp_path / 'other.htm').write_text('<html>Just a moment...</html>', encoding='utf-8')
    with pytest.raises(ValueError, match='other.htm'):
        read_roster_pages(tmp_path)
