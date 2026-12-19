"""
LVAY - Multi-Sport LHSAA Scraper
==================================
Current supported sports:
- Football
- Baseball
- Softball

Features:
- One master scheduled run
- Per-sport ENABLED flags
- Per-sport active season windows
- Sport-specific season-year handling
- Sport-specific class lists
- SQLite storage
- Scrape logging
"""

from removed_games import drop_removed
import os
import re
import time
import sqlite3
from datetime import datetime
from typing import Optional

import requests
from bs4 import BeautifulSoup

DB_PATH = os.environ.get("DB_PATH", "/data/lvay_v2.db")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Content-Type": "application/x-www-form-urlencoded",
}

CLASSIFICATIONS_BY_SPORT = {
    "football": ["1A", "2A", "3A", "4A", "5A"],
    "baseball": ["1A", "2A", "3A", "4A", "5A", "B", "C"],
    "softball": ["1A", "2A", "3A", "4A", "5A", "B", "C"],
    "boys_basketball": ["1A", "2A", "3A", "4A", "5A", "B", "C"],
    "girls_basketball": ["1A", "2A", "3A", "4A", "5A", "B", "C"],
    "boys_soccer": ["1A", "2A", "3A", "4A", "5A"],
    "girls_soccer": ["1A", "2A", "3A", "4A", "5A"],
}

SPORTS = {
    "football": {
        "enabled": os.environ.get("ENABLE_FOOTBALL", "true").lower() == "true",
        "name": "Football",
        "base_url": "https://www.lhsaaonline.org/pr/fbpr/admin/ReportFootballSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/fbpr/admin/RptSearchFootballSchedule.asp",
        "loop_by_class": False,
        "season_mode": "calendar_year",
        "active_start": "08-01",
        "active_end": "12-31",
        "current_season_selector": "1",
        "payload_template": {
            "y": "{season}",
            "resultdate": "",
            "w": "",
            "n": "",
            "d": "",
            "f": "{classification}",
            "tbd": "-1",
            "Submit.x": "49",
            "Submit.y": "8",
            "s": "",
            "n1": "",
            "d1": "",
            "y1": "",
            "paging": "",
        },
        "query_params": {"p": "1"},
    },
    "baseball": {
        "enabled": os.environ.get("ENABLE_BASEBALL", "true").lower() == "true",
        "name": "Baseball",
        "base_url": "https://www.lhsaaonline.org/pr/bpr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/bpr/admin/SearchBaseballSchedule.asp",
        "loop_by_class": True,
        "season_mode": "school_year",
        "active_start": "01-15",
        "active_end": "05-31",
        "payload_template": {
            "y": "1",
            "resultdate": "",
            "n": "",
            "h": "",
            "d": "{classification}",
            "f": "",
            "Submit.x": "37",
            "Submit.y": "11",
            "s": "",
            "paging": "",
            "n1": "",
            "d1": "{classification}",
            "y1": "1",
        },
        "query_params": {"p": "1", "bb": "1"},
    },
    "softball": {
        "enabled": os.environ.get("ENABLE_SOFTBALL", "true").lower() == "true",
        "name": "Softball",
        "base_url": "https://www.lhsaaonline.org/pr/sbpr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/sbpr/admin/SearchSoftballSchedule.asp",
        "loop_by_class": True,
        "season_mode": "school_year",
        "active_start": "01-15",
        "active_end": "05-31",
        "payload_template": {
            "y": "1",
            "resultdate": "",
            "n": "",
            "h": "",
            "d": "{classification}",
            "f": "",
            "Submit.x": "37",
            "Submit.y": "11",
            "s": "",
            "paging": "",
            "n1": "",
            "d1": "{classification}",
            "y1": "1",
        },
        "query_params": {"p": "1", "sb": "1"},
    },
    "boys_basketball": {
        "enabled": os.environ.get("ENABLE_BOYS_BASKETBALL", "true").lower() == "true",
        "name": "Boys Basketball",
        "base_url": "https://www.lhsaaonline.org/pr/bbpr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/bbpr/admin/SearchBoysBasketballSchedule.asp",
        "loop_by_class": True, "season_mode": "school_year",
        # Basketball pulls (scrape, ratings, Sheets) start Oct 19 each fall
        # (Mark, Oct 2026) so early-October runs stay football-only.
        "active_start": "10-19", "active_end": "03-31",
        "current_season_selector": "1",
        "payload_template": {
            "yr": "{season}", "resultdate": "", "n": "", "h": "",
            "d": "{classification}", "f": "", "s": "", "paging": "",
            "n1": "", "d1": "{classification}",
        },
        "query_params": {"p": "1", "bb": "1"},
    },
    "girls_basketball": {
        "enabled": os.environ.get("ENABLE_GIRLS_BASKETBALL", "true").lower() == "true",
        "name": "Girls Basketball",
        "base_url": "https://www.lhsaaonline.org/pr/bbpr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/bbpr/admin/SearchGirlsBasketballSchedule.asp",
        "loop_by_class": True, "season_mode": "school_year",
        "active_start": "10-19", "active_end": "03-31",
        "current_season_selector": "1",
        "payload_template": {
            "yr": "{season}", "resultdate": "", "n": "", "h": "",
            "d": "{classification}", "f": "", "s": "", "paging": "",
            "n1": "", "d1": "{classification}",
        },
        "query_params": {"p": "1", "bb": "2"},
    },
    "boys_soccer": {
        "enabled": os.environ.get("ENABLE_BOYS_SOCCER", "true").lower() == "true",
        "name": "Boys Soccer",
        "base_url": "https://www.lhsaaonline.org/pr/sopr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/sopr/admin/SearchboyssoccerSchedule.asp",
        "loop_by_class": True, "season_mode": "school_year",
        # Soccer ignores the class filter ("d"), so pull district by district
        # ("f"). LHSAA reads boys vs girls from the session, so the referer
        # search page must be opened first or girls silently returns boys.
        "loop_by_district": True, "districts": list(range(1, 13)),
        "session_from_referer": True,
        "active_start": "08-01", "active_end": "03-31",
        "current_season_selector": "1",
        "payload_template": {
            "yr": "{season}", "resultdate": "", "n": "", "h": "",
            "d": "{classification}", "f": "", "s": "", "paging": "",
            "n1": "", "d1": "{classification}",
        },
        "query_params": {"p": "1", "so": "1"},
    },
    "girls_soccer": {
        "enabled": os.environ.get("ENABLE_GIRLS_SOCCER", "true").lower() == "true",
        "name": "Girls Soccer",
        "base_url": "https://www.lhsaaonline.org/pr/sopr/admin/ReportSchedule.asp",
        "referer": "https://www.lhsaaonline.org/pr/sopr/admin/SearchgirlssoccerSchedule.asp",
        "loop_by_class": True, "season_mode": "school_year",
        # Soccer ignores the class filter ("d"), so pull district by district
        # ("f"). LHSAA reads boys vs girls from the session, so the referer
        # search page must be opened first or girls silently returns boys.
        "loop_by_district": True, "districts": list(range(1, 13)),
        "session_from_referer": True,
        "active_start": "08-01", "active_end": "03-31",
        "current_season_selector": "1",
        "payload_template": {
            "yr": "{season}", "resultdate": "", "n": "", "h": "",
            "d": "{classification}", "f": "", "s": "", "paging": "",
            "n1": "", "d1": "{classification}",
        },
        "query_params": {"p": "1", "so": "2"},
    },
}


def now_local() -> datetime:
    return datetime.now()


def month_day(dt: datetime) -> str:
    return dt.strftime("%m-%d")


def is_in_active_window(active_start: str, active_end: str, dt: Optional[datetime] = None) -> bool:
    dt = dt or now_local()
    today_md = month_day(dt)

    if active_start <= active_end:
        return active_start <= today_md <= active_end

    return today_md >= active_start or today_md <= active_end


def resolve_season_year(sport_key: str, dt: Optional[datetime] = None) -> str:
    dt = dt or now_local()
    config = SPORTS[sport_key]

    env_override = os.environ.get(f"{sport_key.upper()}_SEASON_YEAR")
    if env_override:
        return env_override

    mode = config["season_mode"]

    if mode == "calendar_year":
        return str(dt.year)

    if mode == "school_year":
        # Store as end year of school year (e.g. "2026" for 2025-2026)
        # Aug-Dec: current year + 1 (e.g. Aug 2025 → "2026")
        # Jan-Jul: current year (e.g. Apr 2026 → "2026")
        if dt.month >= 8:
            return str(dt.year + 1)
        else:
            return str(dt.year)

    raise ValueError(f"Unknown season_mode for {sport_key}: {mode}")


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    c.execute("""
        CREATE TABLE IF NOT EXISTS games (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sport TEXT NOT NULL,
            school TEXT,
            game_date TEXT,
            opponent TEXT,
            home_away TEXT,
            win_loss TEXT,
            score TEXT,
            week TEXT,
            district TEXT,
            class_ TEXT,
            district_class TEXT,
            opponent_class TEXT,
            tournament TEXT,
            tournament_host TEXT,
            out_of_state TEXT,
            location TEXT,
            season TEXT,
            scraped_at TEXT,
            UNIQUE(sport, school, game_date, opponent, season)
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS scrape_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sport TEXT,
            ran_at TEXT,
            games_found INTEGER,
            status TEXT,
            note TEXT
        )
    """)
    game_columns = {row[1] for row in c.execute("PRAGMA table_info(games)")}
    if "source" not in game_columns:
        c.execute("ALTER TABLE games ADD COLUMN source TEXT")
    if "is_district" not in game_columns:
        c.execute("ALTER TABLE games ADD COLUMN is_district INTEGER DEFAULT 0")
    if "needs_review" not in game_columns:
        c.execute("ALTER TABLE games ADD COLUMN needs_review INTEGER DEFAULT 0")
    c.execute("""
        CREATE TABLE IF NOT EXISTS season_registry (
            sport TEXT NOT NULL,
            season TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            is_locked INTEGER NOT NULL DEFAULT 0,
            source TEXT,
            updated_at TEXT DEFAULT (datetime('now')),
            PRIMARY KEY(sport, season)
        )
    """)

    conn.commit()
    conn.close()


def save_games(games):
    if not games:
        return 0

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    saved = 0
    season_pairs = {(str(g["sport"]), str(g["season"])) for g in games}
    locked = [
        (sport, season)
        for sport, season in season_pairs
        if c.execute(
            """
            SELECT 1 FROM season_registry
            WHERE sport=? AND season=? AND is_locked=1
            """,
            (sport, season),
        ).fetchone()
    ]
    if locked:
        conn.close()
        print(f"  Archive lock: refusing to modify {locked}")
        return 0

    for g in games:
        # LHSAA sometimes posts a final score with the W/L box left blank
        # (e.g. boys soccer Calvary Baptist 6-0 Minden, Dec 7, 2026), which
        # kept the game out of the power ratings. Fill W/L/T from the score
        # the same way football already does. Never overrides a posted result.
        if not str(g.get("win_loss") or "").strip():
            inferred = _football_result_from_score(g.get("score"))
            if inferred:
                g = dict(g, win_loss=inferred)
        try:
            c.execute("""
                INSERT INTO games (
                    sport, school, game_date, opponent, home_away, win_loss, score,
                    week, district, class_, district_class, opponent_class, tournament,
                    tournament_host, out_of_state, location, season, scraped_at
                ) VALUES (
                    :sport, :school, :game_date, :opponent, :home_away, :win_loss, :score,
                    :week, :district, :class_, :district_class, :opponent_class, :tournament,
                    :tournament_host, :out_of_state, :location, :season, :scraped_at
                )
                ON CONFLICT(sport, school, game_date, opponent, season)
                DO UPDATE SET
                    win_loss = excluded.win_loss,
                    score = excluded.score,
                    scraped_at = excluded.scraped_at
            """, g)
            saved += 1
        except sqlite3.Error as e:
            print(f"  DB save error: {e}")

    conn.commit()
    conn.close()
    return saved


def build_payload(template, season, classification=""):
    return {
        k: v.format(season=season, classification=classification)
        for k, v in template.items()
    }


def fetch_page(sport_key, season, classification="", district=None, session=None):
    config = SPORTS[sport_key]
    source_season = season
    if (
        str(season) == resolve_season_year(sport_key)
        and config.get("current_season_selector")
    ):
        source_season = config["current_season_selector"]
    payload = build_payload(
        config["payload_template"], source_season, classification
    )
    if district is not None:
        payload["f"] = str(district)
    headers = HEADERS.copy()
    headers["Referer"] = config["referer"]
    http = session or requests

    try:
        resp = http.post(
            config["base_url"],
            params=config["query_params"],
            data=payload,
            headers=headers,
            timeout=45,
        )
        resp.raise_for_status()

        if "Response Buffer Limit Exceeded" in resp.text:
            print(f"  Buffer overflow: {sport_key} {classification}")
            return None

        return resp.text
    except requests.RequestException as e:
        print(f"  Fetch error ({sport_key} {classification}): {e}")
        return None


def parse_football(html, season):
    soup = BeautifulSoup(html, "html.parser")
    games = []
    seen = set()

    for table in soup.find_all("table"):
        for row in table.find_all("tr"):
            cells = row.find_all("td")
            if len(cells) < 10:
                continue

            t = [c.get_text(strip=True) for c in cells]
            if (
                len(t) != 11
                or not t[0]
                or t[0] == "School"
                or not t[1].startswith("Week ")
            ):
                continue

            identity = (t[0], t[1])
            if identity in seen:
                continue
            seen.add(identity)

            games.append({
                "sport": "football",
                "school": t[0] if len(t) > 0 else "",
                "week": t[1] if len(t) > 1 else "",
                "game_date": t[2] if len(t) > 2 else "",
                "opponent": t[3] if len(t) > 3 else "",
                "location": t[4] if len(t) > 4 else "",
                "class_": t[5] if len(t) > 5 else "",
                "district": t[6] if len(t) > 6 else "",
                "home_away": t[7] if len(t) > 7 else "",
                "out_of_state": t[8] if len(t) > 8 else "",
                "win_loss": t[9] if len(t) > 9 else "",
                "score": t[10] if len(t) > 10 else "",
                "district_class": "",
                "opponent_class": "",
                "tournament": "",
                "tournament_host": "",
                "season": season,
                "scraped_at": datetime.now().isoformat(),
                "source": "LHSAA",
            })

    return games


def parse_schedule_table(html, sport, season):
    soup = BeautifulSoup(html, "html.parser")
    games = []

    for table in soup.find_all("table"):
        for row in table.find_all("tr"):
            cells = row.find_all("td")
            if len(cells) < 10:
                continue

            t = [c.get_text(strip=True) for c in cells]
            if len(t) < 2:
                continue
            if (
                t[0] in ("#", "")
                or not t[1]
                or t[1] in ("#", "School")
            ):
                continue

            games.append({
                "sport": sport,
                "school": t[1] if len(t) > 1 else "",
                "district_class": t[2] if len(t) > 2 else "",
                "game_date": t[3] if len(t) > 3 else "",
                "opponent": t[4] if len(t) > 4 else "",
                "opponent_class": t[5] if len(t) > 5 else "",
                "tournament": t[6] if len(t) > 6 else "",
                "tournament_host": t[7] if len(t) > 7 else "",
                "home_away": t[9] if len(t) > 9 else "",
                "win_loss": t[10] if len(t) > 10 else "",
                "score": t[12] if len(t) > 12 else (t[11] if len(t) > 11 else ""),
                "week": "",
                "district": "",
                "class_": "",
                "out_of_state": "",
                "location": "",
                "season": season,
                "scraped_at": datetime.now().isoformat(),
            })

    return games


def log_scrape(sport, games_found, status, note=""):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT INTO scrape_log (sport, ran_at, games_found, status, note) VALUES (?, ?, ?, ?, ?)",
        (sport, datetime.now().isoformat(), games_found, status, note)
    )
    conn.commit()
    conn.close()


def should_scrape_sport(sport_key: str, dt: Optional[datetime] = None):
    dt = dt or now_local()
    config = SPORTS[sport_key]

    if not config.get("enabled", True):
        return False, "disabled"

    active_start = config.get("active_start")
    active_end = config.get("active_end")

    if active_start and active_end:
        if not is_in_active_window(active_start, active_end, dt):
            return False, f"out_of_window ({active_start} to {active_end})"

    return True, "active"


def scrape_football():
    sport_key = "football"
    season = resolve_season_year(sport_key)

    print(f"\n--- FOOTBALL (season={season}) ---")
    html = fetch_page(sport_key, season)
    if not html:
        log_scrape(sport_key, 0, "error", "No HTML returned")
        raise RuntimeError("Football scrape failed: no HTML returned")

    games = parse_football(html, season)
    print(f"  Parsed {len(games)} games")
    saved = merge_football_games(games)
    log_scrape(sport_key, saved, "success", f"season={season}")
    return saved


FOOTBALL_SOURCE_SCHOOL_ALIASES = {
    "Acadiana Renaissance Charter": "Acadiana Renaissance Charter Academy",
    # LHSAA and the alignments list this school as "Acadiana Christian".
    "Acadiana Christian School": "Acadiana Christian",
    "Morris Jeff": "Morris Jeff Community School",
    "JS Clark Leadership Academy": "J.S. Clark Leadership Academy",
    # False River Academy was renamed Bolton Academy for 2026-27.
    "Bolton Academy": "False River Academy",
}

# Schools left out of LVAY football from 2026 on.  False River Academy is
# JV-only in the LHSAA 2026-27 football alignment, so it has no varsity
# schedule, standings row or power rating.  (Its other sports are unaffected,
# and past football seasons are archived as they were.)
FOOTBALL_EXCLUDED_SCHOOLS = {"False River Academy"}
FOOTBALL_EXCLUSIONS_FROM_SEASON = 2026


def football_opponent_closed(opponent):
    """LHSAA marks a game against a school that shut down by adding "-Closed"
    to the opponent (e.g. "Bolton Academy-Closed"). No game is played, so the
    week is an open week."""
    return bool(re.search(r"[-\s]closed\s*$", str(opponent or ""), re.IGNORECASE))


def football_school_excluded(school, season):
    try:
        season_year = int(str(season)[:4])
    except (TypeError, ValueError):
        return False
    return season_year >= FOOTBALL_EXCLUSIONS_FROM_SEASON and school in FOOTBALL_EXCLUDED_SCHOOLS


# Old spelling -> the name LHSAA uses.  Rows saved under the old spelling are
# renamed (as the school and as an opponent) the next time football is merged.
FOOTBALL_RENAMED_SCHOOLS = {"Acadiana Christian School": "Acadiana Christian"}


def rename_football_schools(conn, season):
    renamed = 0
    for old, new in FOOTBALL_RENAMED_SCHOOLS.items():
        for table, column in (("games", "school"), ("games", "opponent"),
                              ("power_rankings", "school"), ("season_schools", "school")):
            try:
                renamed += conn.execute(
                    f"UPDATE OR IGNORE {table} SET {column}=? "
                    f"WHERE sport='football' AND season=? AND {column}=?",
                    (new, str(season), old),
                ).rowcount
                # Anything left under the old name duplicated a row already saved under the new name.
                conn.execute(
                    f"DELETE FROM {table} WHERE sport='football' AND season=? AND {column}=?",
                    (str(season), old),
                )
            except sqlite3.OperationalError:
                continue
    return renamed


def purge_excluded_football_schools(conn, season):
    """Remove excluded schools' own football rows for a season (opponent rows stay;
    see jv_only_schools.py for how those games are shown and not counted)."""
    try:
        season_year = int(str(season)[:4])
    except (TypeError, ValueError):
        return 0
    if season_year < FOOTBALL_EXCLUSIONS_FROM_SEASON:
        return 0
    removed = 0
    for table in ("games", "power_rankings", "season_schools"):
        for school in FOOTBALL_EXCLUDED_SCHOOLS:
            try:
                removed += conn.execute(
                    f"DELETE FROM {table} WHERE sport='football' AND season=? AND school=?",
                    (str(season), school),
                ).rowcount
            except sqlite3.OperationalError:
                continue
    return removed

# Verified finals used only when the LHSAA schedule report has not populated
# its result columns.  Scores are stored from the named school's perspective.
FOOTBALL_VERIFIED_FINALS_2026 = {
    ("bossier", "north caddo"): "42-7",
    ("north caddo", "bossier"): "7-42",
    ("mckinley", "capitol"): "46-6",
    ("capitol", "mckinley"): "6-46",
    ("church point", "jennings"): "24-8",
    ("jennings", "church point"): "8-24",
    ("kinder", "westlake"): "59-13",
    ("westlake", "kinder"): "13-59",
    ("washington-marion", "lagrange"): "30-0",
    ("lagrange", "washington-marion"): "0-30",
    ("pearl river", "pearl river central, ms"): "28-42",
    ("jesuit", "madison prep"): "28-20",
    ("madison prep", "jesuit"): "20-28",
    ("parkview baptist", "parklane academy, ms"): "14-38",
}


def _football_result_from_score(score):
    """Infer a school's W/L/T when LHSAA supplies a score but no result."""
    numbers = re.findall(r"\d+", str(score or ""))
    if len(numbers) != 2:
        return ""
    school_points, opponent_points = map(int, numbers)
    if school_points > opponent_points:
        return "W"
    if school_points < opponent_points:
        return "L"
    return "T"


def apply_verified_football_result(game, school, opponent, season):
    """Fill trustworthy missing football results without replacing LHSAA data."""
    corrected = dict(game)
    score_numbers = re.findall(r"\d+", str(corrected.get("score") or ""))
    if str(season) == "2026" and len(score_numbers) != 2:
        verified_score = FOOTBALL_VERIFIED_FINALS_2026.get(
            (school.casefold(), opponent.casefold())
        )
        if verified_score:
            corrected["score"] = verified_score
    if not str(corrected.get("win_loss") or "").strip():
        corrected["win_loss"] = _football_result_from_score(corrected.get("score"))
    return corrected


def merge_football_games(games):
    """Overlay official LHSAA rows by school/week without deleting gap fillers.

    The preseason Sportsline import deliberately contains all ten weekly slots.
    LHSAA is authoritative where it has published a row, but an incomplete
    official report must never erase a known preseason opponent.
    """
    if not games:
        return 0

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    season = str(games[0]["season"])
    if c.execute(
        "SELECT 1 FROM season_registry WHERE sport='football' AND season=? AND is_locked=1",
        (season,),
    ).fetchone():
        conn.close()
        print(f"  Archive lock: refusing to modify football {season}")
        return 0

    saved = 0
    purge_excluded_football_schools(conn, season)
    rename_football_schools(conn, season)
    for game in games:
        school = FOOTBALL_SOURCE_SCHOOL_ALIASES.get(game["school"], game["school"])
        opponent = FOOTBALL_SOURCE_SCHOOL_ALIASES.get(game["opponent"], game["opponent"])
        if football_school_excluded(school, season):
            continue
        if football_opponent_closed(opponent):
            # Clear the week (including any preseason gap-fill row) so it shows open.
            c.execute(
                "DELETE FROM games WHERE sport='football' AND season=? "
                "AND school=? AND week=?",
                (season, school, game["week"]),
            )
            continue
        game = apply_verified_football_result(game, school, opponent, season)
        values = (
            game["game_date"], opponent, game["home_away"], game["win_loss"],
            game["score"], game["district"], game["class_"], game["out_of_state"],
            game["location"], game["scraped_at"], "LHSAA",
            "football", season, school, game["week"],
        )
        updated = c.execute(
            """
            UPDATE games SET game_date=?, opponent=?, home_away=?, win_loss=?,
                score=?, district=?, class_=?, out_of_state=?, location=?,
                scraped_at=?, source=?, needs_review=0
            WHERE sport=? AND season=? AND school=? AND week=?
            """,
            values,
        )
        if updated.rowcount == 0:
            c.execute(
                """
                INSERT INTO games (
                    sport, season, school, week, game_date, opponent, home_away,
                    win_loss, score, district, class_, out_of_state, location,
                    scraped_at, source, needs_review
                ) VALUES ('football', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'LHSAA', 0)
                """,
                (
                    season, school, game["week"], game["game_date"], opponent,
                    game["home_away"], game["win_loss"], game["score"],
                    game["district"], game["class_"], game["out_of_state"],
                    game["location"], game["scraped_at"],
                ),
            )
        saved += 1

    from football_forfeits import apply_football_forfeits
    apply_football_forfeits(conn, season)
    c.execute(
        """
        UPDATE season_registry SET
            source='LHSAA official + Louisiana Sportsline gap fill',
            status='active', updated_at=datetime('now')
        WHERE sport='football' AND season=?
        """,
        (season,),
    )
    conn.commit()
    conn.close()
    return saved


def scrape_class_loop_sport(sport_key: str):
    season = resolve_season_year(sport_key)

    print(f"\n--- {sport_key.upper()} (season={season}) ---")
    total = 0
    failed_classes = []

    config = SPORTS[sport_key]
    if config.get("loop_by_district"):
        return scrape_district_loop_sport(sport_key, season)

    classifications = CLASSIFICATIONS_BY_SPORT.get(sport_key, [])

    seen = set()
    for class_ in classifications:
        print(f"  Class {class_}...")
        html = fetch_page(sport_key, season, class_)
        if not html:
            failed_classes.append(class_)
            continue

        games = parse_schedule_table(html, sport_key, season)
        games = drop_removed(sport_key, games)
        for g in games:
            seen.add((g["school"], g["game_date"], g["opponent"]))
        print(f"    Parsed {len(games)} games")
        total += save_games(games)
        time.sleep(2)

    # Basketball: a game a school edits on LHSAA (new opponent, new time)
    # used to leave the old row behind -- e.g. girls Rayville vs Ouachita
    # Parish, Nov 23 2026. Same clean-up soccer has had since Nov 10.
    if sport_key.endswith("_basketball") and not failed_classes and seen:
        removed = remove_stale_games(sport_key, season, seen)
        if removed:
            print(f"  Removed {removed} games no longer on LHSAA (moved or edited)")

    if failed_classes:
        note = f"season={season}; failed_classes={','.join(failed_classes)}"
        log_scrape(sport_key, total, "error", note)
        raise RuntimeError(
            f"{sport_key} scrape incomplete; failed classes: "
            f"{', '.join(failed_classes)}"
        )
    log_scrape(sport_key, total, "success", f"season={season}")
    return total


def remove_stale_games(sport_key: str, season: str, seen) -> int:
    """Delete this season's rows that LHSAA no longer lists (a moved date leaves
    the old row behind, since rows are keyed on the date). Only called after
    every district pulled cleanly. Locked archive seasons are never touched."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if c.execute(
        "SELECT 1 FROM season_registry WHERE sport=? AND season=? AND is_locked=1",
        (sport_key, str(season)),
    ).fetchone():
        conn.close()
        return 0
    rows = c.execute(
        "SELECT rowid, school, game_date, opponent FROM games WHERE sport=? AND season=? "
        "AND COALESCE(source, '') NOT LIKE 'LVAY%'",  # LVAY tournament rows rebuild themselves
        (sport_key, str(season)),
    ).fetchall()
    stale = [r[0] for r in rows if (r[1], r[2], r[3]) not in seen]
    # Safety: never wipe most of a season because of an odd LHSAA response.
    if stale and len(stale) <= max(50, len(rows) // 5):
        c.executemany("DELETE FROM games WHERE rowid=?", [(r,) for r in stale])
        conn.commit()
    else:
        stale = [] if len(stale) > max(50, len(rows) // 5) else stale
    conn.close()
    return len(stale)


def scrape_district_loop_sport(sport_key: str, season: str):
    """Soccer: LHSAA's schedule report filters by district, not class."""
    config = SPORTS[sport_key]
    session = requests.Session()
    total = 0
    failed = []
    seen = set()
    for district in config.get("districts", range(1, 13)):
        if config.get("session_from_referer"):
            try:
                session.get(config["referer"], headers={"User-Agent": HEADERS["User-Agent"]}, timeout=45)
            except requests.RequestException as e:
                print(f"  Referer fetch error ({sport_key} district {district}): {e}")
        print(f"  District {district}...")
        html = fetch_page(sport_key, season, "", district=district, session=session)
        if not html:
            failed.append(str(district))
            continue
        games = parse_schedule_table(html, sport_key, season)
        # Cancelled games are not shown on LVAY (Mark, Nov 2026).
        games = [g for g in games if (g.get("win_loss") or "").strip().lower() != "cancelled"]
        # Games Mark asked to take off even though LHSAA lists them.
        games = drop_removed(sport_key, games)
        for g in games:
            seen.add((g["school"], g["game_date"], g["opponent"]))
        print(f"    Parsed {len(games)} games")
        total += save_games(games)
        time.sleep(2)
    if not failed and seen:
        removed = remove_stale_games(sport_key, season, seen)
        if removed:
            print(f"  Removed {removed} games no longer on LHSAA (moved or cancelled)")
    if failed:
        log_scrape(sport_key, total, "error", f"season={season}; failed_districts={','.join(failed)}")
        raise RuntimeError(f"{sport_key} scrape incomplete; failed districts: {', '.join(failed)}")
    log_scrape(sport_key, total, "success", f"season={season}")
    return total


def scrape_baseball():
    return scrape_class_loop_sport("baseball")


def scrape_softball():
    return scrape_class_loop_sport("softball")


def scrape_sport(sport_key: str):
    config = SPORTS[sport_key]

    if config["loop_by_class"]:
        return scrape_class_loop_sport(sport_key)

    if sport_key == "football":
        return scrape_football()

    raise ValueError(f"No scraper implemented for {sport_key}")


def run_all_sports(only=None):
    """Scrape every in-window sport, or just those in `only` when given."""
    now = now_local()

    print(f"\n{'=' * 60}")
    print(f"LVAY Multi-Sport Scraper — {now.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'=' * 60}")

    init_db()
    total = 0

    for sport_key in SPORTS:
        if only is not None and sport_key not in only:
            print(f"\n--- SKIPPING {sport_key.upper()} (not in this run) ---")
            continue
        do_scrape, reason = should_scrape_sport(sport_key, now)

        if not do_scrape:
            print(f"\n--- SKIPPING {sport_key.upper()} ({reason}) ---")
            log_scrape(sport_key, 0, "skipped", reason)
            continue

        total += scrape_sport(sport_key)

    print(f"\nDONE — {total} records saved/updated")
    return total


if __name__ == "__main__":
    run_all_sports()
