"""Games Mark has asked to take off LVAY even though LHSAA still lists them.

Each entry removes the game for BOTH schools. The scraper drops these rows
before saving, so the next soccer pull also deletes any copy already stored
(remove_stale_games only keeps what LHSAA returned and we kept).

Add a line per game: (sport, school_a, school_b, "M/D/YYYY", note).
"""

import re
from datetime import datetime

REMOVED_GAMES = (
    ("boys_soccer", "Ponchatoula", "Broadmoor", "11/16/2026",
     "Mark, Dec 2 2026: remove from the boys soccer schedule."),
)


def _norm(name):
    value = str(name or "").lower().replace("&", "and")
    return re.sub(r"[^a-z0-9]", "", value)


def _day(value):
    text = str(value or "").strip().split()[0] if str(value or "").strip() else ""
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


_KEYS = {
    (sport, frozenset((_norm(a), _norm(b))), _day(d))
    for sport, a, b, d, _note in REMOVED_GAMES
}


def is_removed(sport_key, school, opponent, game_date):
    key = (sport_key, frozenset((_norm(school), _norm(opponent))), _day(game_date))
    return key in _KEYS


def drop_removed(sport_key, games):
    """Return games minus the ones on the removal list."""
    return [
        g for g in games
        if not is_removed(sport_key, g.get("school"), g.get("opponent"), g.get("game_date"))
    ]
