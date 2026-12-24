"""
LVAY - Multi-Sport Power Rankings Runner
========================================
Reads games from DB, applies optional Google Sheets overrides,
enriches with school_database divisions, runs PowerRatingEngine,
and writes results to:

  power_rankings      — one row per school
  game_power_points   — one row per counted game

Forfeit handling:
  W(f) is normalized to W and L(f) is normalized to L before scoring.
  Per LHSAA practice (confirmed via GeauxPreps audit), a forfeit counts
  exactly like a regular win or loss for power-point purposes.
"""

import json
import os
import re
import sqlite3
from datetime import datetime

import gspread
from google.oauth2.service_account import Credentials

from power_rating_engine import (
    CLASS_RANK,
    GameResult,
    PowerRatingEngine,
    Team,
    TeamRating,
)
from official_record_overrides import (
    find_game_exclusion,
    find_record_override,
    get_game_exclusions,
    get_record_overrides,
)
from district_exceptions import is_non_district_game
from oos_class_corrections import oos_class_correction
from jv_only_schools import is_jv_only_game
from basketball_first_contest import (
    BASKETBALL_SPORTS,
    is_before_first_contest,
    normalize_class,
)
from school_database import (
    get_school,
    loose_school_key,
    resolve_school_spelling,
)

DB_PATH = os.environ.get("DB_PATH", "/data/lvay_v2.db")

SPORT = os.environ.get("RANKINGS_SPORT", "football")
SEASON = os.environ.get("RANKINGS_SEASON", "2026")

GOOGLE_SHEET_ID = os.environ.get(
    "GOOGLE_SHEET_ID",
    "1u_cJBAWTQJIAO36HZTYvPa7QfE0JoOEqx12c1U4t4mk",
)
GOOGLE_SERVICE_ACCOUNT_JSON = (
    os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")
    or os.environ.get("GOOGLE_CREDENTIALS_JSON", "")
)


def load_official_winter_rankings(sport, season):
    """Return official final ratings used when LHSAA removes schedule rows."""
    if str(season) != "2026" or str(sport).lower() not in {
        "boys_basketball",
        "girls_basketball",
        "boys_soccer",
        "girls_soccer",
    }:
        return {}

    path = os.path.join(os.path.dirname(__file__), "winter_alignment_2026.json")
    try:
        with open(path, encoding="utf-8") as source:
            data = json.load(source)
    except (OSError, ValueError):
        return {}
    return data.get(str(sport).lower(), {})


# 2026-27 LHSAA Handbook 18.5.5 #3: "out-of-state opponents" was struck from
# the list of contests that don't count (passed at the Jan 2026 convention).
# #4-#6 now say how OOS games DO count (no play-up points; only games through
# LHSAA's final playing date; first max-number games). Winter season label
# "2027" = 2026-27.
SOCCER_OOS_COUNT_FROM_SEASON = 2027


def soccer_oos_counts(season):
    try:
        return int(str(season)[:4]) >= SOCCER_OOS_COUNT_FROM_SEASON
    except (TypeError, ValueError):
        return False


def exclude_unverified_soccer_oos(sport, is_oos, oos_data, season=None):
    """Through 2025-26 LHSAA omitted soccer OOS contests with no verified
    record. From 2026-27 every soccer OOS contest counts (Handbook 18.5.5)."""
    if season is not None and soccer_oos_counts(season):
        return False
    return (
        str(sport).lower().endswith("_soccer")
        and is_oos
        and not oos_data
    )


def load_soccer_oos_records(sport, season):
    """Out-of-state soccer opponents' records (soccer_oos_records.json).

    Normally empty: build_soccer_oos_records() works these out from our own
    schools' results. An entry here is a manual override and always wins."""
    if not str(sport).lower().endswith("_soccer"):
        return {}
    path = os.path.join(os.path.dirname(__file__), "soccer_oos_records.json")
    try:
        with open(path, encoding="utf-8") as source:
            data = json.load(source)
    except (OSError, ValueError):
        return {}
    out = {}
    for name, rec in (data.get(str(season), {}).get(str(sport).lower(), {}) or {}).items():
        if not isinstance(rec, dict):
            continue
        out[_rating_name_key(name.split(" - ")[0])] = {
            "opponent": name,
            "division": "Unknown",
            "class_": "",
            "opp_wins": int(rec.get("wins") or 0),
            "opp_losses": int(rec.get("losses") or 0),
            "opp_ties": int(rec.get("ties") or 0),
        }
    return out


_STATE_TAG = re.compile(r" - [A-Z]{2} - ")


def build_soccer_oos_records(rows, sport):
    """Out-of-state soccer opponents' records, from Louisiana results only.

    LHSAA's soccer reports value an OOS team by its games against Louisiana
    schools, not its full season (checked against every OOS game played
    through Dec 24, 2026: e.g. Saint Stanislaus MS drew The Willow School and
    beat Northshore, and LHSAA values it at 1-0-1). Each LHSAA school's row is
    flipped to give the opponent's side of that game. Keyed by full name, state
    included, so same-named schools in two states stay apart."""
    records = {}
    flipped = {"W": "opp_losses", "L": "opp_wins", "T": "opp_ties"}
    for row in rows:
        opponent = str(row.get("opponent") or "")
        flag = str(row.get("out_of_state") or "").strip().upper()
        if flag not in ("Y", "YES", "1", "TRUE") and not _STATE_TAG.search(opponent):
            continue
        side = flipped.get(normalize_result(row.get("win_loss"), sport))
        if not side:
            continue
        record = records.setdefault(_rating_name_key(opponent), {
            "opponent": opponent,
            "division": "Unknown",
            "class_": "",
            "opp_wins": 0,
            "opp_losses": 0,
            "opp_ties": 0,
        })
        record[side] += 1
    return records


def _rating_name_key(name):
    return re.sub(r"[^a-z0-9]", "", str(name or "").lower())


def reconcile_incomplete_winter_rating(rating, info, official_record):
    """Use the final published PR only when the archived schedule lost games."""
    if not info or not official_record:
        return False
    official_pr = info.get("official_power_rating")
    if official_pr is None:
        return False
    official_games = sum(official_record)
    if rating.games_played == official_games:
        return False
    rating.power_rating = float(official_pr)
    return True


FOOTBALL_DOUBLE_FORFEITS = ("L(df)", "L(DF)", "DF", "L(dF)")


def normalize_result(wl, sport=""):
    """Collapse forfeits into regular W/L and ties into T.
    Returns one of: 'W', 'L', 'T', or '' for anything unrecognized.

    Football double forfeits (L(df)) count as a loss for BOTH teams, the
    way LHSAA scores them: a game played, 0 win points, but opponent
    quality and division bonus still count. Other sports keep skipping
    them until their rules are verified.
    """
    if wl is None:
        return ""
    s = str(wl).strip()
    if s in ("W", "W(f)"):
        return "W"
    if s in ("L", "L(f)"):
        return "L"
    if s in ("T", "Tie"):
        return "T"
    if str(sport).lower() == "football" and s in FOOTBALL_DOUBLE_FORFEITS:
        return "L"
    return ""


def lookup_school_record(school_records, opponent):
    """Find an opponent's record even when the two spellings differ only
    by punctuation, e.g. "JS Clark" vs "J.S. Clark"."""
    record = school_records.get(opponent)
    if record is not None:
        return record
    key = loose_school_key(opponent)
    for school, rec in school_records.items():
        if loose_school_key(school) == key:
            return rec
    canonical = resolve_school_spelling(opponent)
    if canonical:
        canonical_key = loose_school_key(canonical)
        for school, rec in school_records.items():
            if loose_school_key(resolve_school_spelling(school) or school) == canonical_key:
                return rec
    return None


def football_week_number(week):
    """Return an integer LHSAA football week, or None when it is not a week."""
    match = re.search(r"\d+", str(week or ""))
    return int(match.group()) if match else None


def football_strength_factor(team_name, breakdown, game_meta):
    """Return the LHSAA football strength factor.

    Handbook 14.13: add the sum of every opponent's classification value
    to the sum of every opponent's wins, then divide by games played.
    """
    total = 0.0
    counted = 0

    for game in breakdown:
        week = game.get("week")
        game_key = (team_name, week) if week else (team_name, "")
        meta = game_meta.get(game_key, {})
        opponent_class = strip_district_prefix(meta.get("opp_class", ""))
        class_value = CLASS_RANK.get(opponent_class, 0)
        opponent_wins = int(meta.get("opp_wins", 0) or 0)

        total += class_value + opponent_wins
        counted += 1

    return round(total / counted, 2) if counted else 0.0


FOOTBALL_EXCLUDED_GAMES = {
    # Crescent City closed before the Week 9 West St. John game. LHSAA's
    # final rating uses a 0-7 record and excludes this unplayed 0-1 entry.
    ("2025", "Crescent City", 9, "West St. John"),
}


def filter_regular_season_football_rows(rows, season="2025"):
    """Keep only unique regular-season schedule games, max 10 per school."""
    deduplicated = {}
    for row in rows:
        week = football_week_number(row.get("week"))
        exclusion_key = (
            str(season),
            row.get("school", ""),
            week,
            row.get("opponent", ""),
        )
        if exclusion_key in FOOTBALL_EXCLUDED_GAMES:
            continue
        if week is not None and not 1 <= week <= 10:
            continue
        key = (
            row.get("school", ""),
            str(row.get("game_date") or "").split()[0],
            row.get("opponent", ""),
            normalize_result(row.get("win_loss"), "football"),
            row.get("score", ""),
        )
        existing = deduplicated.get(key)
        if existing is None or (
            football_week_number(existing.get("week")) is None
            and week is not None
        ):
            deduplicated[key] = row

    by_school = {}
    for row in deduplicated.values():
        by_school.setdefault(row.get("school", ""), []).append(row)

    kept = []
    for school_rows in by_school.values():
        def sort_key(row):
            try:
                return (
                    parse_game_date(row.get("game_date") or ""),
                    football_week_number(row.get("week")) or 0,
                )
            except Exception:
                return (
                    datetime.max,
                    football_week_number(row.get("week")) or 0,
                )

        kept.extend(sorted(school_rows, key=sort_key)[:10])
    return kept


def strip_district_prefix(class_str: str) -> str:
    if not class_str:
        return ""
    s = str(class_str).strip()
    if "-" in s:
        parts = s.split("-", 1)
        return parts[1].strip()
    return s


def parse_game_date(game_date: str) -> datetime:
    """Parse LHSAA game dates robustly. Handles both:
      '2/28/2026 6:00:00 PMSat'  (space before day name suffix)
      '2/28/2026Sat'             (no space — tournament format)
    """
    if not game_date:
        raise ValueError("Empty game_date")
    date_part = re.split(r'\s', game_date)[0]        # grab up to first whitespace
    date_part = re.sub(r'[A-Za-z]+$', '', date_part)  # strip trailing day name (Mon, Tue, etc.)
    return datetime.strptime(date_part, "%m/%d/%Y")


def init_tables(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS power_rankings (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            sport           TEXT,
            season          TEXT,
            school          TEXT,
            division        TEXT,
            track           TEXT,
            class_          TEXT,
            district        INTEGER,
            rank            INTEGER,
            power_rating    REAL,
            wins            INTEGER,
            losses          INTEGER,
            ties            INTEGER,
            games_played    INTEGER,
            strength_factor REAL,
            calculated_at   TEXT,
            UNIQUE(sport, season, school)
        )
    """)
    for col in ["strength_factor REAL", "ties INTEGER", "games_played INTEGER", "rank INTEGER", "track TEXT"]:
        try:
            conn.execute(f"ALTER TABLE power_rankings ADD COLUMN {col}")
        except Exception:
            pass

    conn.execute("""
        CREATE TABLE IF NOT EXISTS game_power_points (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            sport          TEXT,
            season         TEXT,
            school         TEXT,
            week           INTEGER,
            opponent       TEXT,
            result         TEXT,
            score          TEXT,
            opp_wins       INTEGER,
            opp_losses     INTEGER,
            opp_ties       INTEGER DEFAULT 0,
            opp_division   TEXT,
            base_pts       REAL,
            div_bonus      REAL,
            opp_quality    REAL,
            total_pts      REAL,
            is_district    INTEGER DEFAULT 0,
            game_date      TEXT,
            home_away      TEXT,
            calculated_at  TEXT,
            UNIQUE(sport, season, school, week)
        )
    """)
    for col in ["game_date TEXT", "home_away TEXT", "opp_ties INTEGER DEFAULT 0"]:
        try:
            conn.execute(f"ALTER TABLE game_power_points ADD COLUMN {col}")
        except Exception:
            pass

    conn.commit()


def get_override_tab_name(sport: str, season: str) -> str:
    return f"{sport.replace('_', ' ').title()} Overrides ({season})"


def get_gspread_client():
    if not GOOGLE_SERVICE_ACCOUNT_JSON:
        print("  No GOOGLE_SERVICE_ACCOUNT_JSON found; skipping overrides")
        return None
    creds_dict = json.loads(GOOGLE_SERVICE_ACCOUNT_JSON)
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_dict, scopes=scopes)
    return gspread.authorize(creds)


def normalize_bool(value) -> bool:
    return str(value or "").strip().lower() in ("true", "1", "yes", "y")


def normalize_text(value) -> str:
    return str(value or "").strip()


def normalize_key_text(value) -> str:
    return str(value or "").strip().lower()


def load_sheet_overrides(sport: str, season: str) -> dict:
    client = get_gspread_client()
    if not client:
        return {}
    tab_name = get_override_tab_name(sport, season)
    try:
        if not GOOGLE_SHEET_ID:
            print("  No GOOGLE_SHEET_ID found; skipping overrides")
            return {}
        sheet = client.open_by_key(GOOGLE_SHEET_ID)
        ws = sheet.worksheet(tab_name)
    except Exception as e:
        print(f"  Override tab not found or unreadable: {tab_name} ({e})")
        return {}
    rows = ws.get_all_records()
    overrides = {}
    for row in rows:
        row_sport = normalize_text(row.get("sport"))
        row_season = normalize_text(row.get("season"))
        school = normalize_key_text(row.get("school"))
        game_date = normalize_text(row.get("game_date"))
        opponent = normalize_key_text(row.get("opponent"))
        active = normalize_bool(row.get("active"))
        if not active:
            continue
        if row_sport != sport or row_season != season:
            continue
        if not school or not game_date or not opponent:
            continue
        key = (row_sport, row_season, school, game_date, opponent)
        overrides[key] = {
            "override_win_loss": normalize_text(row.get("override_win_loss")),
            "override_score": normalize_text(row.get("override_score")),
            "override_home_away": normalize_text(row.get("override_home_away")),
            "notes": normalize_text(row.get("notes")),
        }
    print(f"  Loaded {len(overrides)} active overrides from '{tab_name}'")
    return overrides


COUNTED_RESULTS = ('W', 'L', 'Tie', 'T', 'W(f)', 'L(f)', 'L(df)', 'L(DF)', 'DF')

# Overrides typed in by the Sheet's "Enter Week Scores" form start their notes
# with this tag. They fill in games LHSAA has not scored yet; once LHSAA posts
# its own result, the official result is used instead.
FORM_ENTRY_TAG = "[LVAY form]"


def load_games(conn, season=SEASON, sport=SPORT, include_unscored=False):
    """Load a sport's games. Unscored games are included only on request so
    Sheet overrides can supply a result LHSAA has not posted yet."""
    result_filter = "" if include_unscored else (
        "AND win_loss IN ('W', 'L', 'Tie', 'T', 'W(f)', 'L(f)', "
        "'L(df)', 'L(DF)', 'DF')"
    )
    c = conn.cursor()
    c.execute(f"""
        SELECT school, opponent, win_loss, week, score, game_date,
               class_, district, district_class, out_of_state, home_away,
               opponent_class
        FROM games
        WHERE sport=? AND season=?
          AND TRIM(COALESCE(school, '')) <> ''
          AND TRIM(COALESCE(opponent, '')) <> ''
          {result_filter}
        ORDER BY school, game_date
    """, (sport, season))
    return c.fetchall()


def load_scores(conn, season=SEASON, sport=SPORT):
    c = conn.cursor()
    c.execute("""
        SELECT school, week, score
        FROM games
        WHERE sport=? AND season=?
    """, (sport, season))
    scores = {}
    for r in c.fetchall():
        key = (r["school"], str(r["week"] or "").replace("Week ", "").strip())
        scores[key] = r["score"] or ""
    return scores


def load_oos_opponents(conn, season=SEASON, sport=SPORT):
    c = conn.cursor()
    try:
        columns = {
            row["name"] for row in c.execute("PRAGMA table_info(oos_opponents)")
        }
        optional = [
            name for name in ("opp_ties", "division", "class_")
            if name in columns
        ]
        select_columns = ", ".join(
            ["school", "opponent", "opp_wins", "opp_losses", *optional]
        )
        c.execute(
            f"SELECT {select_columns} FROM oos_opponents "
            "WHERE sport=? AND season=?",
            (sport, season),
        )

        oos = {}
        for r in c.fetchall():
            key = (r["school"], r["opponent"])
            opp_class = r["class_"] if "class_" in optional else ""
            if str(sport).lower() == "football":
                correction = oos_class_correction(season, r["opponent"])
                if correction:
                    opp_class = correction["class"]
            oos[key] = {
                "opponent": r["opponent"],
                "division": r["division"] if "division" in optional else "Unknown",
                "class_": opp_class,
                "opp_wins": r["opp_wins"],
                "opp_losses": r["opp_losses"],
                "opp_ties": r["opp_ties"] if "opp_ties" in optional else 0,
            }
        return oos
    except Exception as e:
        print(f"  OOS load error: {e}")
        return {}


def find_oos_record(oos_lookup, school, opponent):
    if (school, opponent) in oos_lookup:
        return oos_lookup[(school, opponent)]
    opponent_base = opponent.split(" - ")[0].strip().lower()
    for (s, o), data in oos_lookup.items():
        if s != school:
            continue
        o_base = o.split(" - ")[0].strip().lower()
        if opponent_base == o_base or o_base in opponent_base or opponent_base in o_base:
            return data
    return None


def build_school_records(rows, sport=""):
    records = {}
    for r in rows:
        school = r["school"]
        wl = normalize_result(r["win_loss"], sport)
        if school not in records:
            records[school] = {"wins": 0, "losses": 0, "ties": 0}
        if wl == "W":
            records[school]["wins"] += 1
        elif wl == "L":
            records[school]["losses"] += 1
        elif wl == "T":
            records[school]["ties"] += 1
    return records


def apply_override_to_row(row, sport: str, season: str, overrides: dict) -> dict:
    row_data = dict(row)
    key = (
        sport,
        season,
        normalize_key_text(row_data.get("school")),
        normalize_text(row_data.get("game_date")),
        normalize_key_text(row_data.get("opponent")),
    )
    override = overrides.get(key)
    if not override:
        return row_data
    official_result = str(row_data.get("win_loss") or "").strip()
    if (
        override.get("notes", "").startswith(FORM_ENTRY_TAG)
        and official_result in COUNTED_RESULTS
    ):
        # LHSAA has posted this game since the score was entered by hand.
        override_score = override.get("override_score", "")
        official_score = str(row_data.get("score") or "").strip()
        if (
            override.get("override_win_loss") != official_result
            or (override_score and override_score != official_score)
        ):
            print(
                "  [REVIEW] Form score differs from LHSAA for "
                f"{row_data.get('school')} vs {row_data.get('opponent')} "
                f"({row_data.get('game_date')}): form "
                f"{override.get('override_win_loss')} {override_score}, "
                f"LHSAA {official_result} {official_score}. Using LHSAA."
            )
        return row_data
    if override.get("override_win_loss"):
        row_data["win_loss"] = override["override_win_loss"]
    if override.get("override_score"):
        row_data["score"] = override["override_score"]
    if override.get("override_home_away"):
        row_data["home_away"] = override["override_home_away"]
    return row_data


def print_football_division_dump(ratings):
    division_order = [
        "Division I", "Division II", "Division III", "Division IV",
        "Division V",
        "Non-Select Division I", "Non-Select Division II",
        "Non-Select Division III", "Non-Select Division IV",
        "Select Division I", "Select Division II",
        "Select Division III", "Select Division IV",
    ]
    print("\n" + "=" * 54)
    print("FULL DIVISION DUMP (FOR AUDIT)")
    print("=" * 54)
    for division in division_order:
        print(f"\n{division.upper()}")
        print("-" * 54)
        div_list = [r for r in ratings if getattr(r, "division", "") == division]
        div_list = sorted(div_list, key=lambda x: getattr(x, "power_rating", 0), reverse=True)
        if not div_list:
            print("  (no teams)")
            continue
        for i, r in enumerate(div_list, 1):
            print(f"{i:2}. {r.name:<30} PR={round(r.power_rating, 2):>6} | {r.record}")


def _apply_football_seed_tiebreakers(ratings, strength_factors, sport, season):
    """Reorder identical football ratings within a division by LHSAA
    Bylaw 14.11.2-14.11.3 (head to head first for two-team ties).

    Teams keep the overall positions their tied group already holds; only
    the order inside each (rating, division) group changes.
    """
    from football_seeding import build_game_index, seed_division

    def info(name):
        return get_school(name, sport, season) or {}

    games = []
    for r in ratings:
        mine = info(r.name)
        for g in r.breakdown:
            opp = info(g.get("opponent"))
            is_district = bool(
                mine and opp
                and mine.get("class") == opp.get("class")
                and mine.get("district") == opp.get("district")
                and not is_non_district_game(sport, season, r.name, g.get("opponent"))
            )
            games.append({"school": r.name, "opponent": g.get("opponent"),
                          "result": g.get("result"), "is_district": is_district})
    index = build_game_index(games)
    class_of = {r.name: info(r.name).get("class", "") for r in ratings}

    groups = {}
    for position, r in enumerate(ratings):
        key = (r.power_rating, info(r.name).get("division") or r.division)
        groups.setdefault(key, []).append(position)
    for positions in groups.values():
        if len(positions) < 2:
            continue
        teams = [
            {"school": ratings[p].name, "power_rating": ratings[p].power_rating,
             "strength_factor": strength_factors[ratings[p].name], "obj": ratings[p]}
            for p in positions
        ]
        ordered = seed_division(teams, index, class_of)
        for p, team in zip(positions, ordered):
            ratings[p] = team["obj"]


def run_power_rankings(season=SEASON, sport=SPORT):
    print(f"\n{'='*54}")
    print("LVAY Power Rankings Calculator")
    print(f"Sport: {sport.upper()}  Season: {season}")
    print(f"Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*54}")

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    init_tables(conn)

    if str(sport).lower() == "football":
        # Count forfeits whose game date has now passed, even if today's
        # LHSAA scrape failed before reaching the merge step.
        from football_forfeits import apply_football_forfeits
        if apply_football_forfeits(conn, season):
            conn.commit()

    if str(sport).lower() in {
        "boys_soccer", "girls_soccer", "boys_basketball", "girls_basketball",
    }:
        # LVAY tournament finals count until LHSAA posts its own result
        # (Mark, Nov 20, 2026). Never let a site hiccup stop the ratings.
        try:
            from lvay_tournament_finals import apply_tournament_finals
            apply_tournament_finals(conn, sport, season)
        except Exception as exc:
            print(f"  Tournament finals skipped: {exc}")

    raw_rows = load_games(conn, season, sport, include_unscored=True)
    overrides = load_sheet_overrides(sport, season)
    rows = [apply_override_to_row(r, sport, season, overrides) for r in raw_rows]
    # Keep only games with a result: LHSAA's, or one supplied by an override.
    rows = [
        r for r in rows
        if str(r.get("win_loss") or "").strip() in COUNTED_RESULTS
    ]
    jv_only_rows = sum(
        1 for r in rows
        if is_jv_only_game(sport, season, r.get("school"), r.get("opponent"))
    )
    if jv_only_rows:
        rows = [
            r for r in rows
            if not is_jv_only_game(sport, season, r.get("school"), r.get("opponent"))
        ]
        print(
            f"  Excluded {jv_only_rows} JV-only games "
            "(shown on schedules, never counted)"
        )
    if str(sport).lower() in BASKETBALL_SPORTS:
        # Jamborees/scrimmages before a class's first contest date never count
        # (5A-1A: Nov 23, 2026; B & C: Nov 9, 2026). Mark, Nov 22, 2026.
        class_by_school = {}
        for r in rows:
            cls = normalize_class(r.get("class_")) or normalize_class(r.get("district_class"))
            if cls:
                class_by_school.setdefault(_rating_name_key(r.get("school")), cls)

        def _early(r):
            opp_cls = (
                normalize_class(r.get("opponent_class"))
                or class_by_school.get(_rating_name_key(r.get("opponent")), "")
            )
            own_cls = normalize_class(r.get("class_")) or normalize_class(r.get("district_class"))
            return is_before_first_contest(sport, season, r.get("game_date"), own_cls, opp_cls)

        early = [r for r in rows if _early(r)]
        if early:
            rows = [r for r in rows if not _early(r)]
            print(
                f"  Excluded {len(early)} basketball games played before the "
                "class's first contest date (jamborees/scrimmages)"
            )
    if not rows:
        print(f"  No games found for {sport} season {season}")
        conn.close()
        return []
    official_rankings = load_official_winter_rankings(sport, season)
    official_name_keys = {
        _rating_name_key(name) for name in official_rankings
    }

    # The final winter seeding report is authoritative for eligibility.
    # Remove teams and contests that appear in the schedule feed but were
    # excluded from the official final ratings (for example, a school that
    # did not qualify for a rating).
    if official_name_keys:
        before_official_filter = len(rows)
        rows = [
            row for row in rows
            if _rating_name_key(row.get("school")) in official_name_keys
            and _rating_name_key(row.get("opponent")) in official_name_keys
        ]
        official_filtered = before_official_filter - len(rows)
        if official_filtered:
            print(
                f"  Excluded {official_filtered} rows involving schools "
                "absent from the official final winter ratings"
            )

    game_exclusions = get_game_exclusions(sport, season)
    excluded_games = []
    if game_exclusions:
        included_rows = []
        for row in rows:
            exclusion = find_game_exclusion(game_exclusions, row)
            if exclusion:
                excluded_games.append(exclusion)
            else:
                included_rows.append(row)
        rows = included_rows
        if excluded_games:
            print(f"  Excluded {len(excluded_games)} official non-counting games:")
            for exclusion in excluded_games:
                print(
                    "   - "
                    f"{exclusion['school']} vs {exclusion['opponent']} "
                    f"({exclusion['game_date']}): {exclusion['reason']}"
                )

    if sport.lower() == "football":
        all_football_rows = rows
        rows = filter_regular_season_football_rows(all_football_rows, season)
        excluded_rows = len(all_football_rows) - len(rows)
        if excluded_rows:
            print(
                f"  Excluded {excluded_rows} duplicate/postseason football rows "
                "(only the first 10 regular-season games count)"
            )

    # Schedule-table sports do not carry football week numbers.
    if sport.lower() != "football":
        def _sort_key(r):
            try:
                return (r.get("school", ""), parse_game_date(r.get("game_date") or ""))
            except Exception:
                return (r.get("school", ""), datetime.min)
        rows.sort(key=_sort_key)

    oos_lookup = load_oos_opponents(conn, season, sport)
    soccer_oos_file = (
        load_soccer_oos_records(sport, season) if soccer_oos_counts(season) else {}
    )
    soccer_oos_built = (
        build_soccer_oos_records(rows, sport)
        if str(sport).lower().endswith("_soccer") and soccer_oos_counts(season)
        else {}
    )
    print(f"  OOS lookup: {len(oos_lookup)} games loaded")
    print(f"  Loaded {len(rows)} games after applying overrides")

    # Count forfeits for visibility in the run log
    forfeit_count = sum(1 for r in rows if str(r.get("win_loss") or "").strip() in ("W(f)", "L(f)"))
    if forfeit_count:
        print(f"  Forfeits normalized: {forfeit_count} W(f)/L(f) games treated as W/L")
    if sport.lower() == "football":
        double_forfeits = sum(
            1 for r in rows
            if str(r.get("win_loss") or "").strip() in FOOTBALL_DOUBLE_FORFEITS
        )
        if double_forfeits:
            print(
                f"  Double forfeits: {double_forfeits} L(df) games scored as "
                "losses for both teams (LHSAA)"
            )

    scores_lookup = load_scores(conn, season, sport)
    record_rows = rows
    if str(sport).lower() in BASKETBALL_SPORTS and int(season) >= 2027:
        # LHSAA basketball OppQ uses the opponent's in-state record only:
        # out-of-state games are left out of both its wins and its games
        # played (verified against LHSAA's girls report, Nov 22, 2026 —
        # e.g. Starks 1-3 with a Texas win counts as 0-3 for opponents).
        def _row_is_oos(r):
            flag = str(r.get("out_of_state") or "").strip().upper() in ("Y", "YES", "1", "TRUE")
            return flag or get_school(r.get("opponent"), sport, season) is None
        record_rows = [r for r in rows if not _row_is_oos(r)]
    school_records = build_school_records(record_rows, sport)
    record_overrides = get_record_overrides(sport, season)
    for school, (wins, losses, ties) in record_overrides.items():
        school_records[school] = {
            "wins": wins,
            "losses": losses,
            "ties": ties,
        }
    if record_overrides:
        print(
            f"  Applied {len(record_overrides)} official LHSAA "
            f"record overrides"
        )
    print(f"  {len(school_records)} school profiles loaded")

    engine = PowerRatingEngine()
    schools_seen = set()
    unmatched = []
    oos_missing = []

    for r in rows:
        school = r["school"]
        if school in schools_seen:
            continue
        schools_seen.add(school)

        db_info = get_school(school, sport, season)
        division = db_info["division"] if db_info else "Unknown"
        class_ = db_info["class"] if db_info else (r.get("class_") or "")

        if not db_info:
            unmatched.append(school)

        engine.add_team(Team(
            name=school,
            division=division,
            classification=class_ or "",
            sport=sport,
            season=season,
        ))

    unmatched_unique = sorted(set(unmatched))

    print(f"  {len(schools_seen)} schools registered")
    if unmatched_unique:
        print(f"  ⚠️  {len(unmatched_unique)} unmatched schools")
        print("\nUNMATCHED SCHOOLS:")
        for name in unmatched_unique:
            print(f" - {name}")

    game_meta = {}
    date_counters = {}

    for r in rows:
        school = r["school"]
        opponent = r["opponent"]
        wl = r["win_loss"]
        week_str = r["week"] or ""
        game_date = r["game_date"] or ""

        oos_flag = str(r.get("out_of_state") or "").strip().upper() in ("Y", "YES", "1", "TRUE")
        opp_in_db = get_school(opponent, sport, season) is not None
        oos = oos_flag or (not opp_in_db)

        # Normalize forfeits (W(f) -> W, L(f) -> L) and ties (Tie -> T) here.
        # Anything that doesn't map to W/L/T is skipped.
        result = normalize_result(wl, sport)
        if result not in ("W", "L", "T"):
            continue

        # Week number
        if sport.lower() != "football":
            try:
                parsed = parse_game_date(game_date)
                date_key = int(parsed.strftime("%Y%m%d"))
                date_count = date_counters.get((school, date_key), 0)
                date_counters[(school, date_key)] = date_count + 1
                week_num = date_key * 10 + date_count
            except Exception:
                week_num = 0
        else:
            try:
                week_num = int(str(week_str).replace("Week ", "").strip())
            except Exception:
                week_num = 0

        game_key = (school, week_num) if week_num else (school, game_date)

        oos_data = None
        if oos and sport.lower() in ("football", "baseball", "softball"):
            oos_data = find_oos_record(oos_lookup, school, opponent)
        if oos and not oos_data and soccer_oos_file:
            oos_data = soccer_oos_file.get(_rating_name_key(str(opponent).split(" - ")[0]))
        if oos and not oos_data and soccer_oos_built:
            oos_data = soccer_oos_built.get(_rating_name_key(opponent))

        if oos_data:
            opp_wins = oos_data["opp_wins"]
            opp_losses = oos_data["opp_losses"]
            opp_ties = oos_data.get("opp_ties", 0)
            opp_division = oos_data.get("division", "Unknown")
            opp_class = strip_district_prefix(oos_data.get("class_", ""))
            oos = True
        elif oos:
            opp_wins = 0
            opp_losses = 0
            opp_ties = 0
            opp_division = "Unknown"
            raw_opp_class = r.get("opponent_class") or ""
            opp_class = strip_district_prefix(raw_opp_class)
            oos_missing.append(f"{school} vs {opponent} ({game_date})")
        else:
            official_opp_record = find_record_override(
                record_overrides, opponent
            )
            if official_opp_record:
                ow, ol, ot = official_opp_record
                opp_record = {"wins": ow, "losses": ol, "ties": ot}
            else:
                opp_record = lookup_school_record(
                    school_records, opponent
                ) or {"wins": 0, "losses": 0, "ties": 0}
            opp_wins = opp_record["wins"]
            opp_losses = opp_record["losses"]
            opp_ties = opp_record["ties"]
            opp_info = get_school(opponent, sport, season)
            opp_division = opp_info["division"] if opp_info else "Unknown"
            raw_opp_class = r.get("opponent_class") or ""
            # The final alignment report supersedes stale class labels
            # embedded in the schedule feed.
            opp_class = (
                opp_info["class"]
                if official_name_keys and opp_info and opp_info.get("class")
                else strip_district_prefix(raw_opp_class)
                or (opp_info["class"] if opp_info else "")
            )

        if exclude_unverified_soccer_oos(sport, oos, oos_data, season):
            continue

        score = r.get("score") or scores_lookup.get((school, str(week_num)), "")

        game_meta[game_key] = {
            "opponent":    opponent,
            "result":      result,
            "score":       score,
            "opp_wins":    opp_wins,
            "opp_losses":  opp_losses,
            "opp_ties":    opp_ties,
            "opp_division": opp_division,
            "opp_class":    opp_class,
            "game_date":   game_date.split(" ")[0] if game_date else "",
            "home_away":   r.get("home_away") or "",
        }

        engine.add_game(GameResult(
            team=school,
            opponent=opponent,
            result=result,
            sport=sport,
            opponent_wins=opp_wins,
            opponent_losses=opp_losses,
            opponent_ties=opp_ties,
            opponent_division=opp_division,
            opponent_class=opp_class or "",
            opponent_out_of_state=oos,
            week=week_num,
        ))

    if oos_missing:
        print(f"  ⚠️  {len(oos_missing)} OOS games detected (no record data):")
        for m in oos_missing[:10]:
            print(f"      {m}")
        if len(oos_missing) > 10:
            print(f"      ... and {len(oos_missing) - 10} more")

    print("  Calculating power ratings...")
    ratings = engine.rate_all()

    # LHSAA sometimes removes a completed winter schedule from its live
    # schedule report after publishing the final seeding report. Preserve a
    # complete historical ranking field by adding only schools absent from the
    # scrape, using the official final record and power rating already captured
    # in winter_alignment_2026.json.
    rated_names = {_rating_name_key(rating.name) for rating in ratings}
    fallback_count = 0
    for school, info in official_rankings.items():
        if _rating_name_key(school) in rated_names:
            continue
        official_pr = info.get("official_power_rating")
        official_record = find_record_override(record_overrides, school)
        if official_pr is None or not official_record:
            continue
        wins, losses, ties = official_record
        ratings.append(TeamRating(
            name=school,
            sport=sport,
            power_rating=float(official_pr),
            wins=wins,
            losses=losses,
            ties=ties,
            games_played=wins + losses + ties,
            division=info.get("division") or "Unknown",
            breakdown=[],
        ))
        rated_names.add(_rating_name_key(school))
        fallback_count += 1
    if fallback_count:
        print(
            f"  Added {fallback_count} official final-report schools "
            "missing from the live LHSAA schedule report"
        )

    official_by_name = {
        _rating_name_key(school): (school, info)
        for school, info in official_rankings.items()
    }
    reconciled_count = 0
    for rating in ratings:
        official_entry = official_by_name.get(_rating_name_key(rating.name))
        if not official_entry:
            continue
        official_school, info = official_entry
        official_record = find_record_override(
            record_overrides, official_school
        )
        if reconcile_incomplete_winter_rating(
            rating, info, official_record
        ):
            reconciled_count += 1
    if reconciled_count:
        print(
            f"  Reconciled {reconciled_count} incomplete archived schedules "
            "to official final LHSAA ratings"
        )

    if fallback_count or reconciled_count:
        ratings.sort(key=lambda rating: rating.power_rating, reverse=True)
        for rank, rating in enumerate(ratings, start=1):
            rating.rank = rank

    print(f"  Power ratings calculated for {len(ratings)} schools")

    strength_factors = {}
    if sport.lower() == "football":
        strength_factors = {
            rating.name: football_strength_factor(
                rating.name, rating.breakdown, game_meta
            )
            for rating in ratings
        }
        ratings.sort(
            key=lambda rating: (
                rating.power_rating,
                strength_factors[rating.name],
            ),
            reverse=True,
        )
        _apply_football_seed_tiebreakers(ratings, strength_factors, sport, season)
        for rank, rating in enumerate(ratings, start=1):
            rating.rank = rank

    now_str = datetime.now().isoformat()
    c = conn.cursor()

    c.execute("DELETE FROM power_rankings WHERE sport=? AND season=?", (sport, season))
    c.execute("DELETE FROM game_power_points WHERE sport=? AND season=?", (sport, season))

    for r in ratings:
        db_info = get_school(r.name, sport, season)
        division = db_info["division"] if db_info else r.division
        track = db_info["track"] if db_info else "unknown"
        class_ = db_info["class"] if db_info else ""
        district = db_info["district"] if db_info else None

        if sport.lower() == "football":
            strength_factor = strength_factors[r.name]
        else:
            opp_qualities = [
                g["oppq"] for g in r.breakdown if g.get("oppq") is not None
            ]
            strength_factor = (
                round(sum(opp_qualities) / len(opp_qualities), 2)
                if opp_qualities
                else 0.0
            )
        official_record = find_record_override(record_overrides, r.name)
        if official_record:
            stored_wins, stored_losses, stored_ties = official_record
            stored_games = stored_wins + stored_losses + stored_ties
        else:
            stored_wins, stored_losses, stored_ties = (
                r.wins, r.losses, r.ties
            )
            stored_games = r.games_played

        c.execute("""
            INSERT OR REPLACE INTO power_rankings
            (sport, season, school, division, track, class_, district,
             rank, power_rating, wins, losses, ties, games_played,
             strength_factor, calculated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            sport, season, r.name, division, track, class_, district,
            r.rank, r.power_rating, stored_wins, stored_losses, stored_ties,
            stored_games, strength_factor, now_str
        ))

        for g in r.breakdown:
            week_num = g["week"]
            game_key = (r.name, week_num) if week_num else (r.name, "")
            meta = game_meta.get(game_key, {})
            school_info = get_school(r.name, sport, season)
            opp_info = get_school(
                meta.get("opponent", g["opponent"]), sport, season
            )

            is_district = 0
            if school_info and opp_info:
                if (
                    (school_info.get("division") == opp_info.get("division") if sport.endswith("_soccer") else school_info.get("class") == opp_info.get("class"))
                    and school_info.get("district") == opp_info.get("district")
                ):
                    is_district = 1
            if is_district and is_non_district_game(
                sport, season, r.name, meta.get("opponent", g["opponent"])
            ):
                # LHSAA-approved same-district game that doesn't count.
                is_district = 0

            c.execute("""
                INSERT OR REPLACE INTO game_power_points
                (sport, season, school, week, opponent, result, score,
                 opp_wins, opp_losses, opp_ties, opp_division,
                 base_pts, div_bonus, opp_quality, total_pts, is_district,
                 game_date, home_away, calculated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                sport, season, r.name, week_num,
                meta.get("opponent", g["opponent"]),
                g["result"],
                meta.get("score", ""),
                meta.get("opp_wins", 0),
                meta.get("opp_losses", 0),
                meta.get("opp_ties", 0),
                meta.get("opp_division", ""),
                g["base"],
                g["div"],
                g["oppq"],
                g["total"],
                is_district,
                meta.get("game_date", ""),
                meta.get("home_away", ""),
                now_str
            ))

    conn.commit()
    conn.close()

    print(f"\n{'='*54}")
    print(f"DONE!")
    print(f"  Schools ranked:    {len(ratings)}")
    print(f"  Unmatched schools: {len(unmatched_unique)}")
    if oos_missing:
        print(f"  OOS detected:      {len(oos_missing)} games without record data")
    print(f"  Top 5:")
    for r in ratings[:5]:
        print(f"    #{r.rank} {r.name} | PR={r.power_rating} | {r.record} | {r.division}")

    if sport.lower() == "football":
        print_football_division_dump(ratings)

    print(f"{'='*54}\n")

    return ratings


if __name__ == "__main__":
    pass
