import time

import pandas as pd
import requests
from nfl_data_loader.utils.utils import get_webpage_soup
from firecrawl import Firecrawl
from src.utils import pfr_request
import os


def get_approximate_values(update_seasons, api_key=None):
    # Initialize the v2 Firecrawl client (uses FIRECRAWL_API_KEY env var if api_key is None)

    ## If this gets flagged I'll take it down. Legit just 32 page lookups a year.

    client = Firecrawl(api_key=api_key or os.getenv("FIRECRAWL_API_KEY"))

    NFL_SR_ABBR_LIST = [
        'kan', 'jax', 'car', 'rav', 'buf', 'min', 'det', 'atl', 'nwe', 'was',
        'cin', 'nor', 'sfo', 'ram', 'nyg', 'den', 'cle', 'clt', 'oti', 'nyj', 'htx',
        'tam', 'mia', 'pit', 'phi', 'gnb', 'chi', 'dal', 'crd', 'sdg',
        'sea', 'rai'
    ]

    frames = {}

    # Schema definition for JSON extraction
    extraction_schema = {
        "type": "object",
        "properties": {
            "players": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "player_id": {
                            "type": "string",
                            "description": "Unique player ID from their link (e.g. 'AdamIs01' from '/players/A/AdamIs01.htm')"
                        },
                        "name": {
                            "type": "string",
                            "description": "Full name of the player"
                        },
                        "approximate_value": {
                            "type": "integer",
                            "description": "Approximate Value (AV) score of the player. Defaults to 0 if missing."
                        }
                    },
                    "required": ["player_id", "name", "approximate_value"]
                }
            }
        },
        "required": ["players"]
    }

    for season in update_seasons:
        datas = []
        for team_str in NFL_SR_ABBR_LIST:
            url = f'https://www.pro-football-reference.com/teams/{team_str}/{season}_roster.htm'
            try:
                # In Firecrawl v2:
                # - Use client.scrape(...)
                # - Pass formats directly as a list containing the json specification
                doc = client.scrape(
                    url,
                    formats=[
                        {
                            "type": "json",
                            "schema": extraction_schema
                        }
                    ]
                )

                # Check for extracted json response
                data_json = getattr(doc, 'json', None) if not isinstance(doc, dict) else doc.get('json')

                if data_json and 'players' in data_json:
                    for player in data_json['players']:
                        player_id = player.get('player_id')
                        name = player.get('name')

                        if name == 'Team Total' or not player_id:
                            continue

                        datas.append({
                            'player_id': player_id,
                            'name': name,
                            'team': team_str,
                            'season': season,
                            'approximate_value': player.get('approximate_value', 0)
                        })
                else:
                    print(f"Warning: No player data extracted for {url}")
            except Exception as e:
                print(f"Error scraping {url}: {e}")
                print(f"Requires manual intervention: {url}")

        if datas:
            df = pd.DataFrame(datas)
            df['approximate_value'] = df['approximate_value'].fillna(0).astype(int)
            frames[season] = df
        else:
            frames[season] = pd.DataFrame()

    return frames