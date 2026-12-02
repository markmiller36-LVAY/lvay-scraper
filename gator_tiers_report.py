"""Gator Cup girls tier report (Dec 2026, for tournament director Erik Lane).

Pulls LHSAA's live girls soccer power ratings, keeps only the Gator Cup girls
varsity field, ranks them by power rating and sorts them into tiers:
PR #1-7 Premier, #8-14 Championship, #15-21 Elite. Teams past #21 or with no
LHSAA rating are listed separately for the director to place.

Emails go only to the fixed addresses below (no free-form recipients), so the
endpoint key can't be used to send mail to anyone else.
"""
from html import escape

import os

AUDIENCES = ("test", "erik")


def recipients(audience):
    """Addresses come from Render env vars, never from the request.

    test -> REPORT_EMAIL_TO (the pipeline's normal report address, Mark)
    erik -> GATOR_TIERS_DIRECTOR_TO (the director) plus REPORT_EMAIL_TO
    """
    from pipeline_reporter import REPORT_TO
    owner = [a.strip() for a in REPORT_TO.split(",") if a.strip()]
    if audience == "test":
        return owner
    director = [a.strip() for a in os.environ.get("GATOR_TIERS_DIRECTOR_TO", "").split(",") if a.strip()]
    if not director:
        raise ValueError("GATOR_TIERS_DIRECTOR_TO is not set on Render")
    return director + owner

# LHSAA spelling of every school in the girls field.
GIRLS_FIELD = [
    "Bossier", "Minden", "Faith Family Academy", "Caddo Magnet",
    "Providence Classical Academy", "Airline", "Northwood - Shrev.",
    "Huntington", "Captain Shreve", "West Monroe", "Haughton", "Southwood",
    "Parkway", "Prairieville", "Ponchatoula", "Ouachita Parish",
    "University Lab", "Benton", "Alexandria", "Sam Houston", "Pineville",
    "Denham Springs", "Sulphur",
]
# Dec 2, 2026 (Mark): "lock in Faith Family Academy at number 7 team in Premier Tier".
# Locked teams take their slot; everyone else fills the remaining slots by LHSAA PR.
# Tier sizes: Premier 7, Championship 7, Elite = everyone left.
LOCKED = {"Faith Family Academy": ("Premier", 7)}
TIERS = [("Premier", 7), ("Championship", 7), ("Elite", None)]
TIER_COLORS = {"Premier": "#0f766e", "Championship": "#1d4ed8", "Elite": "#7c2d12"}


def _norm(name):
    return " ".join(str(name or "").lower().replace(".", "").split())


def _tier_of(tiers, team):
    for tier in tiers:
        if team in tier["teams"]:
            return tier["name"]
    return None


def build_tiers(rows, field=GIRLS_FIELD):
    """Return {'tiers': [...], 'extra': [...], 'missing': [...], 'ties': [...]}."""
    by_name = {_norm(r.get("school")): r for r in rows}
    rated, missing = [], []
    for school in field:
        row = by_name.get(_norm(school))
        if row is None or row.get("power") is None:
            missing.append(school)
            continue
        rated.append({
            "school": school,
            "power": float(row["power"]),
            "wins": int(row.get("wins") or 0),
            "losses": int(row.get("losses") or 0),
            "ties": int(row.get("ties") or 0),
            "division": row.get("group") or "",
            "lhsaa_rank": row.get("rank"),
        })
    rated = [t for t in rated if t["school"] not in LOCKED]
    missing = [m for m in missing if m not in LOCKED]
    rated.sort(key=lambda t: (-t["power"], t["school"]))
    for i, team in enumerate(rated, 1):
        team["pr_rank"] = i
    by_name_rated = {}
    for school in LOCKED:
        row = by_name.get(_norm(school)) or {}
        by_name_rated[school] = {
            "school": school, "power": float(row["power"]) if row.get("power") is not None else None,
            "wins": int(row.get("wins") or 0), "losses": int(row.get("losses") or 0),
            "ties": int(row.get("ties") or 0), "division": row.get("group") or "",
            "locked": True}
    pool = list(rated)
    tiers, slot = [], 0
    for name, size in TIERS:
        locks = sorted((pos, s) for s, (tier, pos) in LOCKED.items() if tier == name and s in field)
        free = (size - len(locks)) if size else len(pool)
        teams, pool = pool[:free], pool[free:]
        for pos, school in locks:
            teams.insert(min(pos - 1, len(teams)), by_name_rated[school])
        for t in teams:
            slot += 1
            t["rank"] = slot
        prs = [t["pr_rank"] for t in teams if "pr_rank" in t]
        rng = (f"PR #{prs[0]}-{prs[-1]}" if size else f"PR #{prs[0]} and below") if prs else ""
        if locks:
            rng += " + " + ", ".join(s for _p, s in locks) + " (locked)"
        tiers.append({"name": name, "range": rng, "teams": teams})
    extra = []
    ties = []
    flat = [t for tier in tiers for t in tier["teams"] if not t.get("locked")]
    for i in range(len(flat) - 1):
        if flat[i]["power"] == flat[i + 1]["power"] and _tier_of(tiers, flat[i]) != _tier_of(tiers, flat[i + 1]):
            ties.append((flat[i]["school"], flat[i + 1]["school"], flat[i]["power"]))
    return {"tiers": tiers, "extra": extra, "missing": missing, "ties": ties,
            "rated": len(rated)}


def _rec(t):
    if t.get("locked") and t.get("power") is None:
        return "-"
    return f"{t['wins']}-{t['losses']}" + (f"-{t['ties']}" if t["ties"] else "")


def _table(teams, color):
    head = ("<tr>" + "".join(
        f'<th style="padding:6px 8px;text-align:{a};font-size:12px;color:#fff;background:{color}">{h}</th>'
        for h, a in (("#", "center"), ("School", "left"), ("Record", "center"),
                     ("Power", "center"), ("LHSAA Div.", "left"))) + "</tr>")
    body = ""
    for i, t in enumerate(teams):
        bg = "#f8fafc" if i % 2 else "#ffffff"
        body += (f'<tr style="background:{bg}">'
                 f'<td style="padding:6px 8px;text-align:center;font-weight:bold">{t["rank"]}</td>'
                 f'<td style="padding:6px 8px">{escape(t["school"])}{" <b style=\'color:#0f766e\'>(locked)</b>" if t.get("locked") else ""}</td>'
                 f'<td style="padding:6px 8px;text-align:center">{_rec(t)}</td>'
                 f'<td style="padding:6px 8px;text-align:center;font-weight:bold">{"-" if t["power"] is None else format(t["power"], ".2f")}</td>'
                 f'<td style="padding:6px 8px;font-size:12px;color:#475569">{escape(t["division"])}</td></tr>')
    return ('<table cellspacing="0" cellpadding="0" style="width:100%;border-collapse:collapse;'
            f'border:1px solid #e2e8f0;font-size:14px">{head}{body}</table>')


def render_email(result, as_of, test=False):
    parts = ['<div style="font-family:Arial,Helvetica,sans-serif;max-width:640px;margin:0 auto;color:#0f172a">']
    if test:
        parts.append('<div style="background:#fef3c7;border:1px solid #f59e0b;padding:8px 12px;'
                     'margin-bottom:12px;font-size:13px"><b>TEST EMAIL</b> - sent to Mark only. '
                     'Erik has not received this.</div>')
    parts.append('<div style="background:#0f172a;color:#fff;padding:14px 16px">'
                 '<div style="font-size:12px;letter-spacing:1px;color:#5eead4">LOUISIANA VS ALL Y\'ALL</div>'
                 '<div style="font-size:22px;font-weight:bold">GATOR CUP 2026 - GIRLS TIERS</div>'
                 '<div style="font-size:13px;color:#cbd5e1">For approval by Coach Erik Lane</div></div>')
    parts.append(f'<p style="font-size:14px">LHSAA girls soccer power ratings as of <b>{escape(as_of or "unknown")}</b>. '
                 f'{result["rated"]} of {len(GIRLS_FIELD)} tournament teams have an LHSAA rating. '
                 'Faith Family Academy is locked in as the #7 team in Premier. Everyone else is tiered by LHSAA power rating: next 6 Premier, next 7 Championship, the rest Elite.</p>')
    for tier in result["tiers"]:
        color = TIER_COLORS[tier["name"]]
        parts.append(f'<h3 style="margin:18px 0 6px;color:{color}">{tier["name"]} '
                     f'<span style="font-size:13px;color:#64748b;font-weight:normal">({tier["range"]})</span></h3>')
        parts.append(_table(tier["teams"], color) if tier["teams"]
                     else '<p style="font-size:13px;color:#64748b">No teams.</p>')
    if result["extra"] or result["missing"]:
        parts.append('<h3 style="margin:18px 0 6px;color:#b45309">Needs placement</h3><ul style="font-size:14px">')
        for t in result["extra"]:
            parts.append(f'<li>#{t["rank"]} {escape(t["school"])} ({_rec(t)}, {t["power"]:.2f}) - outside the top 21</li>')
        for s in result["missing"]:
            parts.append(f'<li>{escape(s)} - no LHSAA power rating (not on the LHSAA report)</li>')
        parts.append('</ul>')
    if result["ties"]:
        parts.append('<h3 style="margin:18px 0 6px;color:#b45309">Tied at a tier line</h3><ul style="font-size:14px">')
        for a, b, p in result["ties"]:
            parts.append(f'<li>{escape(a)} and {escape(b)} are both {p:.2f}</li>')
        parts.append('</ul>')
    parts.append('<p style="font-size:14px">Reply to approve these tiers or send any changes, '
                 'and we\'ll post them on the Gator Cup page.</p>'
                 '<p style="font-size:12px;color:#64748b">Source: lhsaaonline.org Girls\' Soccer Power Rating Report. '
                 'Sent by the LVAY Pipeline.</p></div>')
    return "".join(parts)


def send(audience="test", fetch=None, sender=None):
    """Build and email the report. Returns a summary dict."""
    if audience not in AUDIENCES:
        raise ValueError(f"audience must be one of {AUDIENCES}")
    to = recipients(audience)
    if fetch is None:
        from winter_parity import fetch_report as fetch
    if sender is None:
        from pipeline_reporter import email_report as sender
    report = fetch("girls_soccer")
    result = build_tiers(report.get("rows") or [])
    as_of = report.get("as_of")
    test = audience == "test"
    subject = ("[TEST] " if test else "") + f"Gator Cup Girls Tiers for approval - LHSAA PR as of {as_of}"
    sent = sender(subject, render_email(result, as_of, test=test), to=to)
    return {"sent": bool(sent), "audience": audience, "recipients": len(to), "as_of": as_of,
            "tiers": {t["name"]: [x["school"] for x in t["teams"]] for t in result["tiers"]},
            "needs_placement": [x["school"] for x in result["extra"]] + result["missing"]}
