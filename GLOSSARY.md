# Madden Ratings

A rating history for every rostered NFL player, built from Madden video game ratings and on-field value.

## Language

**Season**:
An NFL year, named for the calendar year in which it starts.
_Avoid_: Madden year

**Launch rating**:
A player's rating as released with a Madden title, before in-season updates.

**Overall rating**:
The single 0-99 score summarising a player.
_Avoid_: OVR

**Skill**:
One of the individual ratings, such as speed or awareness.
_Avoid_: Attribute, stat

**Madden ID**:
This dataset's identity for a player on the Madden side, the same in every **Season**.

**Player ID**:
The league's GSIS identifier for a player.
_Avoid_: gsis_id

**Match**:
The pairing of one Madden entry with one rostered player.

**Manual match**:
A hand-reviewed ruling on who a Madden name is, or that it is nobody on the roster.

**Unsure match**:
A plausible pairing left unmade for a person to review.

**Missed rating**:
A Madden entry matched to no player.

**Rating source**:
Whether an **Overall rating** is Madden's own or estimated.

**Rating method**:
How an **Overall rating** was obtained: from Madden, from the player's last rating adjusted for age, or from the average of similar players.

**Approximate value**:
Pro Football Reference's single number for a player's contribution over a **Season**; the 2025 file holds estimates until the real values are loaded.
_Avoid_: AV score
