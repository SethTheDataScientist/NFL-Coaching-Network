"""Scrape one season of NFL staffs from Wikipedia and clean it into the project's format.

Called by update_network.R. Can also be run alone:
    python pipeline/scrape_staff.py --season 2026

Reads   Python Scrapers/nfl_staff_updated_OC.csv   hand-cleaned history (never modified)
        Python Scrapers/role_mapping_summary_v3.csv  role text -> category lookup
        pipeline/config/*.csv                       play-callers, name aliases, staff fixes
Writes  Python Scrapers/staff_by_season/nfl_staff_<season>.csv
        Python Scrapers/staff_by_season/review_<season>.csv   things worth a human look
"""
import argparse
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parent.parent
SCRAPERS = ROOT / "Python Scrapers"
CONFIG = ROOT / "pipeline" / "config"
OUT = SCRAPERS / "staff_by_season"
sys.path.insert(0, str(SCRAPERS))
from scraper_retry_from_csv_debug import NFL_TEAMS, get_team_name_for_year  # noqa: E402

COLUMNS = ["Team", "Year", "Role", "Name", "role_cleaned", "is_interim", "role_category",
           "role_subcategory", "position_group", "position_subgroup", "side_of_ball", "role_original"]
SUFFIX = {"jr", "jr.", "sr", "sr.", "ii", "iii", "iv", "phd", "ph.d."}
COACH_SECTIONS = {"Head", "Offense", "Defense", "Special Teams"}
SCRAPE_ERRORS = []


# ---------------------------------------------------------------- scraping
def fetch(team, year):
    url = f"https://en.wikipedia.org/wiki/{year}_{get_team_name_for_year(team, year).replace(' ', '_')}_season"
    for attempt in range(4):
        try:
            r = requests.get(url, timeout=20, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code == 200:
                return r.text
            err = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            err = type(e).__name__
        time.sleep(2 * (attempt + 1))
    SCRAPE_ERRORS.append(f"{team}: {err} from {url}")
    return ""


def section_of(heading):
    h = heading.lower()
    if "head coach" in h:
        return "Head"
    if "offens" in h:
        return "Offense"
    if "defens" in h:
        return "Defense"
    if "special" in h:
        return "Special Teams"
    return "Other"


def parse_staff(html):
    """[(section, role, name)] from the staff box, found by content rather than section name."""
    soup = BeautifulSoup(html, "lxml")
    best = []
    for table in soup.find_all("table", class_="toccolours"):
        rows, section = [], "Other"
        for el in table.find_all(["b", "th", "dt", "li"]):
            if el.name != "li":
                if not el.find_parent("li"):
                    section = section_of(el.get_text(" ", strip=True))
                continue
            text = re.sub(r"\[[^\]]*\]", "", el.get_text(" ", strip=True))
            text = re.sub(r"[—-]", "–", text)            # history stores every dash as an en dash
            if " – " in text:
                role, name = text.rsplit(" – ", 1)       # last dash: roles can contain one too
                rows.append((section, role.strip(), name.strip()))
        if any(r.lower().startswith("head coach") for _, r, _ in rows) and len(rows) > len(best):
            best = rows
    return best


def split_names(raw):
    """'Ike Brown, Andrew Papirio' -> two people; drops vacancies and trailing notes."""
    interim = bool(re.search(r"\b(interim|acting)\b", raw, re.I))
    raw = re.sub(r"\([^)]*\)", "", raw)
    raw = re.sub(r"\s+(fired|resigned|died|suspended|released|retired|hired)\b.*$", "", raw, flags=re.I)
    names = []
    for part in (p.strip() for p in raw.split(",")):
        if part.lower() in SUFFIX:
            continue
        if part and not re.fullmatch(r"(vacant|tbd|tba|none|open)", part, re.I):
            names.append(re.sub(r"\s+", " ", part))
    return names, interim


# ---------------------------------------------------------------- roles
def load_role_map():
    m = pd.read_csv(SCRAPERS / "role_mapping_summary_v3.csv", keep_default_na=False)
    return {r.role_cleaned: r for r in m.itertuples()}


POSITIONS = [  # first match wins
    (r"quarterback", "Offense", "QB", "Quarterbacks Coach"),
    (r"running ?back", "Offense", "RB", "Running Backs Coach"),
    (r"receiver", "Offense", "WR", "Wide Receivers Coach"),
    (r"tight end", "Offense", "TE", "Tight Ends Coach"),
    (r"offensive line|tackles|guards", "Offense", "OL", "Offensive Line Coach"),
    (r"defensive (line|end|tackle)|front seven|edge", "Defense", "DL", "Defensive Line Coach"),
    (r"linebacker", "Defense", "LB", "Linebackers Coach"),
    (r"cornerback|safet|secondary|defensive back|nickel", "Defense", "DB", "Defensive Backs Coach"),
]


def classify(role, section, lookup):
    """-> (category, subcategory, position_group, position_subgroup, side, how)"""
    r = re.sub(r"\s+", " ", role.lower()).strip()
    side = section if section in ("Offense", "Defense") else None
    if side is None:                                     # e.g. listed under "Head coaches"
        if re.search(r"defens|linebacker|secondary|cornerback|safet", r):
            side = "Defense"
        elif re.search(r"offens|quarterback|receiver|running back|tight end", r):
            side = "Offense"
    game = re.search(r"\b(pass|passing|run|running) game coordinator", r)
    hit = lookup.get(r)
    if hit is not None and not (hit.role_category == "Uncategorized" and section in COACH_SECTIONS):
        cat, sub, side_known = hit.role_category, hit.role_subcategory, hit.side_of_ball
        # "Pass game coordinator" alone does not say which side; the staff box does.
        if cat == "Coordinator" and game and side and side != side_known:
            kind = "Passing" if game.group(1).startswith("pass") else "Run"
            return cat, f"{side[:-1]}ive {kind} Game Coordinator", "", "", side, "side from section"
        return cat, sub, hit.position_group, hit.position_subgroup, side_known, "mapped"

    if section not in COACH_SECTIONS:
        return "Uncategorized", "Uncategorized", "", "", "N/A", "non-coaching"
    base = re.sub(r"^(interim|acting)\s+", "", r)
    if not re.search(r"assistant (offensive|defensive) coordinator", base):
        for word, s in (("offensive", "Offense"), ("defensive", "Defense")):
            if re.search(rf"\b{word} coordinator", base):
                return "Coordinator", f"{word.capitalize()} Coordinator", "", "", s, "rule"
    if game:
        s = side or "Offense"
        kind = "Passing" if game.group(1).startswith("pass") else "Run"
        return "Coordinator", f"{s[:-1]}ive {kind} Game Coordinator", "", "", s, "rule"
    if "special teams" in base:
        return "Position Coach - Special Teams", "Special Teams Coach", "ST", "", "Special Teams", "rule"
    if not re.search(r"quality control|fellow|analyst|intern|assistant to", base):
        for pat, s, grp, sub in POSITIONS:
            if re.search(pat, base):
                return f"Position Coach - {s}", sub, grp, "", s, "rule"
    if base.startswith("head coach") and not re.search(r"assistant|manager|operations|research|administ", base):
        return "Head Coach", "Head Coach", "", "", "Both", "rule"
    if side and not re.search(r"operations|administ|director of team", base):
        word = "Offensive" if side == "Offense" else "Defensive"
        return "Specialist Coach", f"{word} Assistant", "", "", side, "rule"
    return "Uncategorized", "Uncategorized", "", "", "N/A", "unclassified"


# ---------------------------------------------------------------- names
def name_key(n):
    parts = re.sub(r"[^a-z ]", "", n.lower().replace("–", " ")).split()
    while len(parts) > 2 and parts[-1] in {s.strip(".") for s in SUFFIX}:
        parts.pop()
    return "".join(parts)


def config(name, cols):
    path = CONFIG / name
    return pd.read_csv(path, comment="#", keep_default_na=False) if path.exists() else pd.DataFrame(columns=cols)


def canonical_names(df, history, review):
    """Reuse the spelling already in the history so a coach keeps one node."""
    aliases = config("name_aliases.csv", ["wikipedia_name", "network_name"])
    alias = dict(zip(aliases.wikipedia_name, aliases.network_name))
    known, keys = set(history.Name), {}
    for n in history.sort_values("Year").Name:
        keys.setdefault(name_key(n), []).append(n)
    recent = history[history.Year >= df.Year.max() - 8]
    by_last = {}
    for n in recent.Name.unique():
        if n.split():
            by_last.setdefault(n.split()[-1].lower(), []).append(n)

    def fix(n):
        if n in alias:
            return alias[n]
        if n in known:
            return n
        spellings = keys.get(name_key(n))
        if spellings:
            return max(set(spellings), key=spellings.count)
        first = n.split()[0].lower().strip(".")
        near = [c for c in by_last.get(n.split()[-1].lower(), [])
                if c.split()[0].lower()[:3] == first[:3]]
        if near:
            review.append(("possible same person", "", n, " / ".join(near)))
        return n

    df["Name"] = df.Name.map({n: fix(n) for n in df.Name.unique()})
    return df


# ---------------------------------------------------------------- play-callers
def add_play_callers(df, history, season, review):
    """Play-calling head coaches get a second row as OC/DC, as in the hand-cleaned history."""
    cfg = config("play_calling_head_coaches.csv", ["season", "team", "coach", "side", "include", "note"])
    cfg = cfg[cfg.season.astype(int) == season]
    hcs = df[df.role_category == "Head Coach"]
    prev = history[(history.Year == season - 1)]
    prev_hc = set(zip(*[prev[prev.role_category == "Head Coach"][c] for c in ("Team", "Name")]))
    prev_oc = prev[(prev.role_category == "Coordinator") & prev.side_of_ball.isin(["Offense", "Defense"])]
    new = []
    for hc in hcs.itertuples():
        rows = cfg[(cfg.team == hc.Team) & (cfg.coach == hc.Name)]
        if len(rows):
            sides = [r.side for r in rows.itertuples() if str(r.include).upper() == "TRUE"]
        else:
            was = prev_oc[(prev_oc.Team == hc.Team) & (prev_oc.Name == hc.Name)]
            sides = sorted(set(was.side_of_ball)) if (hc.Team, hc.Name) in prev_hc else []
            review.append(("play-caller not in config", hc.Team, hc.Name,
                           f"carried over from {season - 1}: {', '.join(sides)}" if sides else "assumed not calling plays"))
        for side in sides:
            title = "Offensive Coordinator" if side == "Offense" else "Defensive Coordinator"
            if ((df.Team == hc.Team) & (df.Name == hc.Name) & (df.role_subcategory == title)).any():
                continue
            role = title.capitalize()
            new.append([hc.Team, season, role, hc.Name, role.lower(), False, "Coordinator", title, "", "", side, role])
    unused = set(cfg.coach) - set(hcs.Name)
    review.extend(("config coach is not a listed head coach", "", c, "check spelling") for c in sorted(unused))
    return pd.concat([df, pd.DataFrame(new, columns=COLUMNS)], ignore_index=True)


# ---------------------------------------------------------------- main
def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--season", type=int, required=True)
    season = ap.parse_args().season
    OUT.mkdir(exist_ok=True)

    history = pd.read_csv(SCRAPERS / "nfl_staff_updated_OC.csv", low_memory=False)
    history = history[(history.Year < season) & history.Name.notna()]
    for f in sorted(OUT.glob("nfl_staff_*.csv")):       # seasons scraped since the hand-cleaned file
        y = int(f.stem[-4:])
        if y < season:
            history = pd.concat([history[history.Year != y], pd.read_csv(f)], ignore_index=True)

    with ThreadPoolExecutor(4) as pool:
        pages = list(pool.map(lambda t: fetch(t, season), NFL_TEAMS))

    lookup, review, rows = load_role_map(), [], []
    for team, html in zip(NFL_TEAMS, pages):
        for section, role, raw in parse_staff(html):
            names, interim = split_names(raw)
            interim = interim or bool(re.match(r"(interim|acting)\b", role, re.I))
            cat, sub, grp, subgrp, side, how = classify(role, section, lookup)
            for name in names:
                if how in ("rule", "unclassified"):
                    review.append(("new role title", team, name, f"{role} -> {cat} / {sub}"))
                rows.append([team, season, role, name, role.lower(), interim, cat, sub, grp, subgrp, side, role])
    df = pd.DataFrame(rows, columns=COLUMNS)

    # Hand fixes: coaches who left mid-season vanish from the page but still belong to the staff.
    fixes = config("staff_fixes.csv", ["season", "team", "action", "role", "name", "section", "note"])
    for fx in fixes[fixes.season.astype(int) == season].itertuples():
        if fx.action == "remove":
            df = df[~((df.Team == fx.team) & (df.Name == fx.name) & ((fx.role == "") | (df.Role == fx.role)))]
        else:
            cat, sub, grp, subgrp, side, _ = classify(fx.role, fx.section, lookup)
            df.loc[len(df) + 10000] = [fx.team, season, fx.role, fx.name, fx.role.lower(), False,
                                       cat, sub, grp, subgrp, side, fx.role]

    df = canonical_names(df.reset_index(drop=True), history, review)
    df = df.drop_duplicates(["Team", "Name", "role_cleaned"]).reset_index(drop=True)

    # Refuse to write a partial season: every team needs a head coach and a real staff.
    coaches = df[df.role_category.str.contains("Coach|Coordinator")]
    n = coaches.groupby("Team").Name.nunique().reindex(NFL_TEAMS, fill_value=0)
    has_hc = set(df[df.role_category == "Head Coach"].Team)
    bad = [f"{t} ({n[t]} coaches{'' if t in has_hc else ', no head coach'})"
           for t in NFL_TEAMS if n[t] < 10 or t not in has_hc]
    if bad:
        print("\n".join(SCRAPE_ERRORS))
        sys.exit(f"Incomplete staff data for {season}, nothing written: " + "; ".join(bad))

    df = add_play_callers(df, history, season, review)

    target = OUT / f"nfl_staff_{season}.csv"
    if target.exists():
        key = lambda d: set(zip(d.Team, d.Name, d.role_category))
        allowed = {"Head Coach", "Coordinator", "Position Coach - Defense", "Position Coach - Offense", "Specialist Coach"}
        old = pd.read_csv(target)
        gone = {k for k in key(old) - key(df) if k[2] in allowed}
        for t, who, cat in sorted(gone):
            review.append(("no longer listed since last run", t, who, f"{cat}: add to staff_fixes.csv if they coached this season"))
    df.to_csv(target, index=False)
    pd.DataFrame(review, columns=["issue", "team", "name", "detail"]).sort_values(["issue", "team"]).to_csv(
        OUT / f"review_{season}.csv", index=False)
    new_people = coaches[~coaches.Name.isin(history.Name)].Name.nunique()
    print(f"{season}: {df.Team.nunique()} teams, {len(df)} staff rows, {coaches.Name.nunique()} coaches "
          f"({new_people} new to the network), {len(review)} items to review")


if __name__ == "__main__":
    main()
