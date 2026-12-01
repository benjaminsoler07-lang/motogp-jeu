"""Season-specific MotoGP imports; preview + explicit commit, never modify archives."""
import hmac
import json
import re
import secrets
import unicodedata
from datetime import datetime, date
from flask import abort, flash, redirect, render_template, request, session, url_for
from itsdangerous import URLSafeTimedSerializer, BadSignature
from sqlalchemy import text
from motogp_schedule import API_BASE, MotoGPAPIError, extract_sessions
from motogp_bulk import suggest_motogp_event
import requests
from rider_metadata import country_code

CATEGORY = "737ab122-76e1-4081-bedb-334caaa18c70"
FACTORY = {"ducati lenovo team", "aprilia racing", "red bull ktm factory racing",
           "monster energy yamaha motogp", "honda hrc castrol"}
TARGETS = {"riders": "admin_riders", "teams": "admin_teams", "calendar": "admin_calendar"}

def fetch_list(path, params):
    try:
        r = requests.get(API_BASE + path, params=params, timeout=(4, 12),
                         allow_redirects=False, headers={"Accept": "application/json",
                         "User-Agent": "PronoGP-Season/1.0"})
        if r.status_code != 200 or len(r.content) > 5_000_000:
            raise MotoGPAPIError("API MotoGP indisponible ou réponse trop volumineuse.")
        payload = r.json()
        if isinstance(payload, dict):
            payload = payload.get("data") or payload.get(path.strip("/"))
        if not isinstance(payload, list) or not payload:
            raise MotoGPAPIError("Aucune donnée publiée pour cette saison.")
        return [r for r in payload[:200] if isinstance(r, dict)]
    except (requests.RequestException, ValueError) as exc:
        raise MotoGPAPIError("API inaccessible ou format inattendu.") from exc

def identity(value):
    value = unicodedata.normalize("NFKD", str(value).casefold().replace("™", ""))
    return " ".join("".join(c for c in value if not unicodedata.combining(c)).split())

def category_ok(cat):
    return isinstance(cat, dict) and (cat.get("id") == CATEGORY or
        str(cat.get("name", "")).lower().replace("™", "").strip() == "motogp")

def year_ok(value, year):
    if isinstance(value, dict):
        value = value.get("year")
    return str(value) == str(year)

def rider_row(r, year, team_name):
    steps = [r.get("current_career_step")] + (r.get("career_steps") or []) + (r.get("career") or [])
    for step in steps:
        if not isinstance(step, dict) or not year_ok(step.get("season"), year):
            continue
        if not category_ok(step.get("category")) or step.get("in_grid") is False:
            continue
        number = str(step.get("number") or "")
        name = " ".join(str(r.get(k) or "").strip() for k in ("name", "surname")).strip()
        if re.fullmatch(r"[0-9]{1,3}", number) and 2 <= len(name) <= 90:
            return {"name": "#" + number + " " + name, "detail": team_name,
                    "nationality": country_code(r.get("country")) or country_code(r.get("nationality")),
                    "rookie": step.get("rookie") is True or step.get("is_rookie") is True}
    return None

def catalog_rows(kind, year):
    teams = fetch_list("/teams", {"categoryUuid": CATEGORY, "seasonYear": year})
    rows = {}
    if kind == "teams":
        for team in teams:
            name = str(team.get("name") or "").strip()
            if not 2 <= len(name) <= 100 or team.get("published") is False:
                continue
            if team.get("season") and not year_ok(team["season"], year):
                continue
            typ = str(team.get("type") or "").lower()
            suggested = ("official" if identity(name) in FACTORY or typ in ("factory","official")
                         else "satellite" if typ in ("independent","satellite") else "")
            rows[name.casefold()] = {"name": name, "kind": suggested,
                                    "detail": str((team.get("constructor") or {}).get("name") or "")}
    else:
        for team in teams:
            for rider in team.get("riders") or []:
                if not isinstance(rider, dict):
                    continue
                row = rider_row(rider, year, str(team.get("name") or ""))
                if row:
                    rows[row["name"].casefold()] = row
        # The current directory must never be treated as the requested year's roster.
        # Only career steps explicitly matching that year and MotoGP can supplement it.
        try:
            roster = fetch_list("/riders", {})
        except MotoGPAPIError:
            roster = []
        allowed = {str(r.get("id")): str(t.get("name") or "") for t in teams
                   for r in (t.get("riders") or []) if isinstance(r, dict) and r.get("id")}
        for rider in roster:
            if str(rider.get("id")) not in allowed:
                continue
            row = rider_row(rider, year, allowed[str(rider["id"])])
            if row:
                rows[row["name"].casefold()] = row
    if not rows:
        raise MotoGPAPIError("Aucun catalogue MotoGP vérifiable pour cette année. Réessaie après publication ou utilise la saisie manuelle.")
    return sorted(rows.values(), key=lambda r: r["name"].casefold())

def calendar_rows(year):
    events = fetch_list("/events", {"seasonYear": year})
    rows = {}
    for e in events:
        if str(e.get("kind") or "").upper() != "GP":
            continue
        if not year_ok(e.get("season"), year):
            continue
        if str(e.get("status") or "").upper() in ("CANCELLED", "CANCELED"):
            continue
        external = str(e.get("id") or "")
        name = str(e.get("name") or e.get("shortname") or "").strip()[:120]
        if not re.fullmatch(r"[a-zA-Z0-9-]{1,80}", external) or not name:
            continue
        days = []
        for option in (e.get("schedule") or {}).get("options") or []:
            try:
                days.append(datetime.fromisoformat(str(option["dateStart"]).replace("Z","+00:00")).date())
            except (ValueError, KeyError, TypeError):
                continue
        sessions = extract_sessions(e)
        if days:
            day = max(days)
        else:
            # date_end is the published event boundary; no fabricated session time.
            try:
                day = datetime.fromisoformat(str(e["date_end"]).replace("Z","+00:00")).date()
            except (KeyError, ValueError, TypeError):
                continue
        if day.year != year:
            continue
        rows[external] = {"name": name, "date": day.isoformat(), "external_id": external,
                          "sessions": sessions, "detail": "Horaires disponibles" if sessions else "Date prévisionnelle"}
    if not rows:
        raise MotoGPAPIError("Aucun GP daté vérifiable pour cette saison.")
    return sorted(rows.values(), key=lambda r: (r["date"],r["name"]))

def register_season_import(app, api):
    engine = api["engine"]
    @app.route("/admin/import/<kind>", methods=["GET", "POST"])
    def admin_season_import(kind):
        if not api["is_admin"]():
            abort(403)
        if kind not in TARGETS:
            abort(404)
        if not engine:
            abort(503)
        api["ensure_db_bootstrap"]()
        year = api["selected_season_year"]()
        target = url_for(TARGETS[kind], season=year)
        with engine.connect() as conn:
            status = conn.execute(text("SELECT archived FROM seasons WHERE year=:y"), {"y":year}).fetchone()
        if status is None or status[0]:
            abort(403)
        if not session.get("v2_csrf"):
            session["v2_csrf"] = secrets.token_urlsafe(32)
        signer = URLSafeTimedSerializer(app.secret_key, salt="season-catalog-import-v1")
        if request.method == "POST":
            if not hmac.compare_digest(str(request.form.get("csrf") or ""), session["v2_csrf"]):
                abort(403)
            try:
                payload = signer.loads(request.form.get("preview") or "", max_age=1200)
                if payload["year"] != year or payload["kind"] != kind:
                    raise ValueError("Aperçu de la mauvaise saison.")
                choices = {int(i) for i in request.form.getlist("rows")}
                rows = payload["rows"]
                missing = payload.get("missing", [])
                deactivate = {int(i) for i in request.form.getlist("deactivate")}
                if (not choices and not deactivate) or any(i < 0 or i >= len(rows) for i in choices) or any(i < 0 or i >= len(missing) for i in deactivate):
                    raise ValueError("Sélectionne les données à importer.")
                count = 0
                with engine.begin() as conn:
                    locked = conn.execute(text("SELECT archived FROM seasons WHERE year=:y FOR UPDATE"), {"y":year}).fetchone()
                    if locked is None or locked[0]:
                        raise ValueError("Saison archivée : import refusé.")
                    if kind in ("riders", "teams"):
                        table, column = ("season_riders", "rider") if kind=="riders" else ("season_teams", "team")
                        current = {identity(r[0]):r[0] for r in conn.execute(text(f"SELECT {column} FROM {table} WHERE season_year=:y"), {"y":year})}
                        for i in sorted(deactivate):
                            conn.execute(text(f"UPDATE {table} SET active=FALSE WHERE season_year=:y AND {column}=:n"), {"y":year,"n":missing[i]})
                    for i in sorted(choices):
                        row = rows[i]
                        if row.get("existing"):
                            continue
                        p = {"y": year, "n": row["name"]}
                        if kind in ("riders", "teams") and identity(row["name"]) in current:
                            continue
                        if kind == "riders":
                            result = conn.execute(text("""
                                INSERT INTO season_riders(season_year,rider,active,nationality,rookie)
                                VALUES (:y,:n,TRUE,:nationality,:rookie) ON CONFLICT(season_year,rider)
                                DO NOTHING
                            """), {**p,"nationality":country_code(row.get("nationality")),"rookie":row.get("rookie") is True})
                        elif kind == "teams":
                            p["k"] = request.form.get("kind_" + str(i)) or ""
                            if p["k"] not in ("official","satellite"):
                                raise ValueError("Précise le type de chaque écurie sélectionnée.")
                            result = conn.execute(text("""
                                INSERT INTO season_teams(season_year,team,kind,active)
                                VALUES (:y,:n,:k,TRUE) ON CONFLICT(season_year,team)
                                DO NOTHING
                            """), p)
                        else:
                            wid = str(year) + "-api-" + row["external_id"]
                            cfg = {"id":wid,"label":row["name"],"date":row["date"],
                                   "season_year":year,"bonus_questions":[],"cancelled":False,
                                   "sessions":row["sessions"],"motogp_external_id":row["external_id"]}
                            # Same date already present? Keep its identity, scores and settings.
                            result = conn.execute(text("""
                                INSERT INTO weekends(weekend_id,config_json,updated_at)
                                SELECT :wid,CAST(:cfg AS jsonb),NOW()
                                WHERE NOT EXISTS (SELECT 1 FROM weekends
                                    WHERE config_json->>'season_year'=:ys
                                      AND (config_json->>'date'=:day OR
                                           config_json->>'motogp_external_id'=:eid))
                                ON CONFLICT(weekend_id) DO NOTHING
                            """), {"wid":wid,"cfg":json.dumps(cfg,ensure_ascii=False),"ys":str(year),
                                   "day":row["date"],"eid":row["external_id"]})
                        count += result.rowcount
                flash(str(count) + " ajout(s), " + str(len(deactivate)) + " entrée(s) masquée(s) sur demande ; archives conservées.")
                return redirect(target)
            except (BadSignature, ValueError, KeyError, TypeError) as exc:
                flash("Import refusé : " + ("aperçu expiré ou invalide." if isinstance(exc, BadSignature) else str(exc)))
                return redirect(target)
        rows, error = [], ""
        try:
            rows = calendar_rows(year) if kind == "calendar" else catalog_rows(kind,year)
        except MotoGPAPIError as exc:
            error = str(exc)
        matched_events = set()
        with engine.connect() as conn:
            if kind == "riders":
                existing = {r[0] for r in conn.execute(text("SELECT rider FROM season_riders WHERE season_year=:y"), {"y":year})}
            elif kind == "teams":
                existing = {r[0] for r in conn.execute(text("SELECT team FROM season_teams WHERE season_year=:y"), {"y":year})}
            else:
                local = conn.execute(text("SELECT weekend_id, config_json FROM weekends WHERE config_json->>'season_year'=:y"), {"y":str(year)}).fetchall()
                existing = {(r[1] or {}).get("date") for r in local}
                for wid, cfg in local:
                    match = suggest_motogp_event(wid, rows)
                    if match:
                        matched_events.add(match["external_id"])
                    if (cfg or {}).get("motogp_external_id"):
                        matched_events.add(cfg["motogp_external_id"])
        existing_keys = {identity(v) for v in existing if v}
        for row in rows:
            row["existing"] = (identity(row["date"] if kind == "calendar" else row["name"]) in existing_keys or (kind == "calendar" and row["external_id"] in matched_events))
        imported_keys = {identity(row["name"]) for row in rows}
        missing = sorted(v for v in existing if v and identity(v) not in imported_keys) if rows and kind in ("riders","teams") else []
        token = signer.dumps({"year":year,"kind":kind,"rows":rows,"missing":missing}) if rows else ""
        return render_template("admin_season_import.html", name=api["current_player"](request)[0],
                               year=year, kind=kind, rows=rows, error=error, preview=token,
                               csrf=session["v2_csrf"], target=target, missing=missing)
