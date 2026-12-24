import json

import run_power_rankings
from run_power_rankings import (
    build_soccer_oos_records,
    exclude_unverified_soccer_oos,
    load_soccer_oos_records,
    soccer_oos_counts,
    load_official_winter_rankings,
    reconcile_incomplete_winter_rating,
)
from power_rating_engine import GameResult, PowerRatingEngine, Team, TeamRating


def test_unverified_soccer_oos_is_excluded():
    assert exclude_unverified_soccer_oos("boys_soccer", True, None)
    assert exclude_unverified_soccer_oos("girls_soccer", True, None)
    assert not exclude_unverified_soccer_oos("boys_soccer", False, None)
    assert not exclude_unverified_soccer_oos(
        "boys_soccer", True, {"opp_wins": 10}
    )
    assert not exclude_unverified_soccer_oos("football", True, None)


def test_official_boys_soccer_fallback_contains_removed_schedules():
    official = load_official_winter_rankings("boys_soccer", "2026")
    assert official["Comeaux"]["official_power_rating"] == 7.39
    assert official["Comeaux"]["official_record"] == "4-11-4"
    assert load_official_winter_rankings("boys_soccer", "2027") == {}


def test_incomplete_archived_schedule_uses_official_final_rating():
    rating = TeamRating(
        name="Sarah T. Reed",
        sport="boys_soccer",
        power_rating=9.71,
        wins=9,
        losses=8,
        ties=2,
        games_played=19,
    )
    changed = reconcile_incomplete_winter_rating(
        rating,
        {"official_power_rating": 8.31},
        (9, 10, 2),
    )
    assert changed
    assert rating.power_rating == 8.31


def test_complete_schedule_keeps_calculated_rating():
    rating = TeamRating(
        name="Jesuit",
        sport="boys_soccer",
        power_rating=17.84,
        wins=16,
        losses=0,
        ties=1,
        games_played=17,
    )
    changed = reconcile_incomplete_winter_rating(
        rating,
        {"official_power_rating": 17.84},
        (16, 0, 1),
    )
    assert not changed
    assert rating.power_rating == 17.84


def test_soccer_oos_counts_from_2026_27_handbook():
    # 18.5.5 #3 no longer excludes out-of-state opponents (2026-27)
    assert soccer_oos_counts("2027")
    assert not soccer_oos_counts("2026")
    assert not exclude_unverified_soccer_oos("girls_soccer", True, None, "2027")
    assert not exclude_unverified_soccer_oos("boys_soccer", True, None, "2027")
    assert exclude_unverified_soccer_oos("boys_soccer", True, None, "2026")


def test_soccer_oos_override_file(tmp_path, monkeypatch):
    (tmp_path / "soccer_oos_records.json").write_text(json.dumps(
        {"2027": {"girls_soccer": {"Harmony - FL - FHSAA": {"wins": 1}}}}
    ))
    monkeypatch.setattr(run_power_rankings, "__file__", str(tmp_path / "x.py"))
    recs = load_soccer_oos_records("girls_soccer", "2027")
    assert recs["harmony"]["opp_wins"] == 1
    assert load_soccer_oos_records("football", "2027") == {}
    assert load_soccer_oos_records("girls_soccer", "2026") == {}


def _row(school, opponent, result, oos=""):
    return {"school": school, "opponent": opponent, "win_loss": result,
            "out_of_state": oos}


def _wlt(record):
    return record["opp_wins"], record["opp_losses"], record["opp_ties"]


def test_soccer_oos_records_are_built_from_louisiana_results():
    stan = "Saint Stanislaus - MS - MHSAA"
    recs = build_soccer_oos_records([
        _row("The Willow School", stan, "Tie"),
        _row("Northshore", stan, "L"),
        _row("Brother Martin", "Gulfport - MS - MHSAA", "W", "Y"),
        _row("Dutchtown", "Lake Howell - FL - FHSAA", ""),
        _row("Jesuit", "Holy Cross", "W"),
    ], "boys_soccer")
    assert _wlt(recs["saintstanislausmsmhsaa"]) == (1, 0, 1)
    assert _wlt(recs["gulfportmsmhsaa"]) == (0, 1, 0)
    # unplayed OOS games and Louisiana opponents get no built record
    assert len(recs) == 2


def test_same_named_oos_schools_stay_apart():
    recs = build_soccer_oos_records([
        _row("Jesuit", "Central - MS - MHSAA", "L"),
        _row("Barbe", "Central - TX - UIL", "W"),
    ], "boys_soccer")
    assert _wlt(recs["centralmsmhsaa"]) == (1, 0, 0)
    assert _wlt(recs["centraltxuil"]) == (0, 1, 0)


def test_willow_and_northshore_match_lhsaa_dec_24_2026():
    """Points for the OOS game change; the rest of the schedule already matched."""
    built = build_soccer_oos_records([
        _row("The Willow School", "Saint Stanislaus - MS - MHSAA", "T"),
        _row("Northshore", "Saint Stanislaus - MS - MHSAA", "L"),
    ], "boys_soccer")["saintstanislausmsmhsaa"]

    def points(team, result):
        engine = PowerRatingEngine()
        engine.add_team(Team(name=team, division="Division I", classification="5A",
                             sport="boys_soccer", season="2027"))
        engine.add_game(GameResult(
            team=team, opponent=built["opponent"], result=result,
            sport="boys_soccer", opponent_wins=built["opp_wins"],
            opponent_losses=built["opp_losses"], opponent_ties=built["opp_ties"],
            opponent_division="Unknown", opponent_class="",
            opponent_out_of_state=True, week=1))
        return engine.rate_all()[0].power_rating

    willow, northshore = points("The Willow School", "T"), points("Northshore", "L")
    # season points without the OOS game: 102.25 over 11, 48.25 over 10
    assert round((102.25 + 3.625) / 12, 2) == 8.82 and abs(willow - 3.625) < 0.006
    assert round((48.25 + northshore) / 11, 2) == 4.45
