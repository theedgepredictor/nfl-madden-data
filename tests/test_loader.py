from src.extracts.rosters import load_roster

MATCHING_COLUMNS = ['season', 'player_id', 'pfr_id', 'name', 'birth_date', 'team', 'jersey_number', 'years_exp',
                    'position', 'position_group', 'high_pos_group', 'draft_number', 'rookie_year']


def test_roster_has_the_columns_matching_needs():
    roster = load_roster(2025)
    assert set(MATCHING_COLUMNS) <= set(roster.columns)
    assert roster['player_id'].is_unique
    assert roster['birth_date'].notna().mean() > 0.95


def test_pipeline_modules_import():
    import madden_runner  # noqa: F401
