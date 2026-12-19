import gator_tiers_report as g


def rows():
    out = []
    for i, school in enumerate(g.GIRLS_FIELD):
        if school == "Faith Family Academy":
            continue
        out.append({"school": school, "power": 10 - i * 0.4, "wins": 1, "losses": 0,
                    "ties": 0, "group": "Division I", "rank": i + 1})
    out.append({"school": "Barbe", "power": 99, "wins": 9, "losses": 0, "ties": 0})
    return out


def test_faith_locked_seventh_in_premier():
    r = g.build_tiers(rows())
    prem, champ, elite = r["tiers"]
    assert [len(t["teams"]) for t in r["tiers"]] == [7, 7, 9]
    assert prem["teams"][6]["school"] == "Faith Family Academy" and prem["teams"][6]["locked"]
    assert [t["rank"] for t in prem["teams"]] == list(range(1, 8))
    assert champ["teams"][0]["pr_rank"] == 7
    assert all(t["school"] != "Barbe" for tier in r["tiers"] for t in tier["teams"])
    assert r["missing"] == [] and r["extra"] == []


def test_name_matching_ignores_periods_and_case():
    r = g.build_tiers([{"school": "northwood - shrev", "power": 3.0}], field=["Northwood - Shrev."])
    assert r["rated"] == 1


def test_tie_at_tier_line_flagged():
    data = [{"school": f"T{i}", "power": 9 - i} for i in range(8)]
    data[7]["power"] = data[6]["power"]
    r = g.build_tiers(data, field=[d["school"] for d in data])
    assert r["ties"]


def test_recipients_from_env_only(monkeypatch):
    import pipeline_reporter
    monkeypatch.setattr(pipeline_reporter, "REPORT_TO", "owner-x")
    monkeypatch.delenv("GATOR_TIERS_DIRECTOR_TO", raising=False)
    assert g.recipients("test") == ["owner-x"]
    try:
        g.recipients("erik")
        assert False, "should require the director env var"
    except ValueError:
        pass
    monkeypatch.setenv("GATOR_TIERS_DIRECTOR_TO", "director-y")
    assert g.recipients("erik") == ["director-y", "owner-x"]


def test_send_marks_test_email(monkeypatch):
    import pipeline_reporter
    monkeypatch.setattr(pipeline_reporter, "REPORT_TO", "owner-x")
    sent = {}

    def sender(subject, body, to=None):
        sent.update(subject=subject, to=to, body=body)
        return True

    g.send("test", fetch=lambda s: {"as_of": "x", "rows": rows()}, sender=sender)
    assert sent["to"] == ["owner-x"] and sent["subject"].startswith("[TEST]")
    assert "TEST EMAIL" in sent["body"]
