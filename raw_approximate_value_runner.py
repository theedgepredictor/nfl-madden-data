import sys

from src.extracts.approximate_value import AV_DIR, read_roster_pages


def approximate_value_runner(folder):
    """Save AV for each season whose 32 roster pages are in `folder`. Nothing is written unless all are complete."""
    for season, df in read_roster_pages(folder).items():
        df.to_csv(AV_DIR / f'{season}.csv', index=False)
        print(f'{season}: {len(df)} players')


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit('usage: python raw_approximate_value_runner.py <folder of saved roster pages>')
    approximate_value_runner(sys.argv[1])
