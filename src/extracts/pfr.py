import os

import pandas as pd
from firecrawl import Firecrawl

from src.extracts.approximate_value import TEAMS


def get_approximate_values(update_seasons, api_key=None):
    client = Firecrawl(api_key=api_key or os.environ['FIRECRAWL_API_KEY'])
    frames = {}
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
                            "description": "Approximate Value (AV) score of the player. Omit team totals. Never impute missing scores."
                        }
                    },
                    "required": ["player_id", "name", "approximate_value"]
                }
            }
        },
        "required": ["players"]
    }

    for season in update_seasons:
        rows = []
        for team in TEAMS:
            url = f'https://www.pro-football-reference.com/teams/{team}/{season}_roster.htm'
            try:
                doc = client.scrape(url, formats=[{'type': 'json', 'schema': extraction_schema}])
            except Exception:
                raise RuntimeError(f'AV fetch failed for {team} {season}') from None
            payload = doc.get('json') if isinstance(doc, dict) else doc.json
            players = (payload or {}).get('players')
            if not isinstance(players, list) or not players:
                raise ValueError(f'Missing roster for {team} {season}')
            for player in players:
                if player.get('name') != 'Team Total':
                    rows.append(dict(player, season=season, team=team))
        frames[season] = pd.DataFrame(rows)
    return frames
