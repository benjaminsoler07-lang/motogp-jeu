"""Same scoreboard for the home indicators and the general standings page.

The point totals are delegated to the application's current scoring routine.
No writes and no change to the established PronoGP rules.
"""


def world_championship_points(prediction, result):
    """6/3 by position, plus 12/6 for a complete podium; no score before validation."""
    keys = ("wc_p1", "wc_p2", "wc_p3")
    actual = [(result.get(k) or "").strip().casefold() for k in keys]
    if not all(actual) or len(set(actual)) != 3:
        return 0
    picks = [(prediction.get(k) or "").strip().casefold() for k in keys]
    seen = set()
    score = 0
    for i, pick in enumerate(picks):
        if pick and pick in actual and pick not in seen:
            score += 6 if pick == actual[i] else 3
            seen.add(pick)
    if picks == actual:
        score += 12
    elif set(picks) == set(actual):
        score += 6
    return score


def build_season_standings(
    weekends, load_results, load_pronos, load_reviews, compute_points,
    championship_scores=None,
):
    totals = {}
    gp_scored = []
    rounds = []
    for w in weekends:
        if w.get("cancelled"):
            continue
        wid = (w.get("id") or "").strip()
        if not wid:
            continue
        results = load_results(wid)
        if not results:
            continue
        gp_scored.append({"id": wid, "label": w.get("label", wid)})
        pronos_by_player = load_pronos(wid)
        reviews = load_reviews(wid)
        round_scores = {}
        for player_name, prediction in pronos_by_player.items():
            pts = compute_points(
                prediction, results, w, player_name=player_name, reviews=reviews,
            )
            detail = {
                "q": pts["qualif"]["total"],
                "s": pts["sprint"]["total"],
                "gp": pts["gp"]["total"],
                "bonus": pts["bonus"]["total"],
                "total": pts["total"],
            }
            round_scores[player_name] = detail["total"]
            if player_name not in totals:
                totals[player_name] = {
                    "player": player_name, "q": 0.0, "s": 0.0,
                    "gp": 0.0, "bonus": 0.0, "championnat": 0.0, "total": 0.0, "gps": 0,
                }
            score = totals[player_name]
            for key, value in detail.items():
                score[key] = round(score[key] + value, 2)
            score["gps"] += 1
        rounds.append({
            "id": wid, "label": w.get("label", wid), "scores": round_scores,
        })
    # Scores computed from source predictions on every request, never accumulated in storage.
    names = {" ".join(name.lower().split()): name for name in totals}
    seen = set()
    for player_name, points in (championship_scores or {}).items():
        normalized = " ".join(player_name.lower().split())
        if normalized in seen:
            continue
        seen.add(normalized)
        name = names.get(normalized, player_name)
        if name not in totals:
            totals[name] = {"player": name, "q": 0.0, "s": 0.0,
                            "gp": 0.0, "bonus": 0.0, "championnat": 0.0,
                            "total": 0.0, "gps": 0}
        totals[name]["championnat"] = points
        totals[name]["total"] = round(totals[name]["total"] + points, 2)
    rows = list(totals.values())
    rows.sort(key=lambda r: (r["total"], r["gps"]), reverse=True)
    return rows, gp_scored, rounds


def individual_season_summary(rows, name, normalize_pseudo):
    """Choose the exact same position and total presented in the standings."""
    normalized = normalize_pseudo(name) if name else ""
    for position, row in enumerate(rows, start=1):
        if normalize_pseudo(row["player"]) == normalized:
            return {"points": row["total"], "rank": position}
    return {"points": 0.0, "rank": None}
