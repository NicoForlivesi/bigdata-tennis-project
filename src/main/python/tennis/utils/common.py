"""Shared helpers: loading and normalising the raw Sackmann files.

Conventions used by every script of the project:
- years 1990-2026, singles only (main tour, qualifying/challenger/futures, ITF);
- player ids are prefixed with the tour ("A104925", "W203281") because ATP and WTA ids collide;
- match_id = "<tour>-<tourney_id>-<match_num>", with "-2", "-3", ... appended to later
  duplicates (main-draw and qualifying files reuse the same tourney_id + match_num);
- surfaces are capitalised ("clay" -> "Clay"), missing surface -> "Unknown".
"""
import os
import re

import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))
RAW_DIR = os.path.join(ROOT, "datasets", "big", "sackmann")
OUT_DIR = os.path.join(ROOT, "datasets", "big", "tennis")
SAMPLE_DIR = os.path.join(ROOT, "datasets", "sample")
CALIBRATION_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "calibration.json")

YEARS = range(1990, 2027)
FILE_PATTERNS = [
    ("ATP", "atp/atp_matches_{y}.csv"),
    ("ATP", "atp/atp_matches_qual_chall_{y}.csv"),
    ("ATP", "atp/atp_matches_futures_{y}.csv"),
    ("WTA", "wta/wta_matches_{y}.csv"),
    ("WTA", "wta/wta_matches_qual_itf_{y}.csv"),
]
SIDES = ("w", "l")
STATS = ["ace", "df", "svpt", "1stIn", "1stWon", "2ndWon", "SvGms"]
# Stats required to generate the points (SvGms is optional).
REQUIRED_STATS = ["ace", "df", "svpt", "1stIn", "1stWon", "2ndWon"]

MATCH_COLUMNS = (
    ["match_id", "tour", "tourney_id", "tourney_name", "tourney_date", "year", "tourney_level",
     "surface", "round", "best_of", "winner_id", "loser_id", "score"]
    + [f"{s}_{c}" for s in SIDES for c in STATS]
)
PLAYER_COLUMNS = ["player_id", "tour", "name", "hand", "ioc"]


def source_files(years=YEARS):
    """List of (tour, relative path) of the raw match files that exist, in a fixed order."""
    files = []
    for y in years:
        for tour, pattern in FILE_PATTERNS:
            rel = pattern.format(y=y)
            if os.path.exists(os.path.join(RAW_DIR, rel)):
                files.append((tour, rel))
    return files


def prefix_id(tour, ids):
    return tour[0] + ids.astype(str).str.replace(r"\.0$", "", regex=True)


def validate_stats(m):
    """Return a Series with the reason why each match cannot be used ('' = valid)."""
    reason = pd.Series("", index=m.index)
    reason = reason.mask(m["winner_id"] == m["loser_id"], "same_player")  # errors in the source
    for s in SIDES:
        st = {c: m[f"{s}_{c}"] for c in REQUIRED_STATS}
        checks = [
            ("missing_stats", pd.concat(st.values(), axis=1).isna().any(axis=1)),
            ("negative", pd.concat(st.values(), axis=1).lt(0).any(axis=1)),
            ("no_serve_points", st["svpt"] <= 0),
            ("1stIn>svpt", st["1stIn"] > st["svpt"]),
            ("1stWon>1stIn", st["1stWon"] > st["1stIn"]),
            ("ace>1stWon", st["ace"] > st["1stWon"]),
            ("df>2nd_serves", st["df"] > st["svpt"] - st["1stIn"]),
            ("2ndWon>2nd_in", st["2ndWon"] > st["svpt"] - st["1stIn"] - st["df"]),
        ]
        for name, bad in checks:
            reason = reason.mask((reason == "") & bad.fillna(False), name)
    return reason


def load_matches(years=YEARS):
    """All raw singles matches with normalised columns, plus 'valid_reason' ('' = usable).

    Returned rows keep the raw order (file order, then row order): match ids depend on it.
    """
    frames = []
    for file_idx, (tour, rel) in enumerate(source_files(years)):
        d = pd.read_csv(os.path.join(RAW_DIR, rel), dtype=str, keep_default_na=True)
        d["tour"] = tour
        d["source_file"] = rel
        d["file_idx"] = file_idx
        frames.append(d)
    m = pd.concat(frames, ignore_index=True)

    for c in [f"{s}_{c}" for s in SIDES for c in STATS] + ["best_of", "match_num"]:
        m[c] = pd.to_numeric(m[c], errors="coerce")
    m["winner_id"] = [t[0] + str(i) for t, i in zip(m["tour"], m["winner_id"])]
    m["loser_id"] = [t[0] + str(i) for t, i in zip(m["tour"], m["loser_id"])]
    m["surface"] = m["surface"].fillna("Unknown").str.capitalize()
    m["tourney_date"] = m["tourney_date"].str[:8]
    m["year"] = m["source_file"].str[-8:-4].astype(int)  # season (file year), not date year
    m["score"] = m["score"].fillna("")
    m["best_of"] = m["best_of"].fillna(3).astype(int)

    base = m["tour"] + "-" + m["tourney_id"] + "-" + m["match_num"].astype("Int64").astype(str)
    dup = base.groupby(base).cumcount()
    m["match_id"] = base.where(dup == 0, base + "-" + (dup + 1).astype(str))
    assert m["match_id"].is_unique

    m["valid_reason"] = validate_stats(m)
    return m


def load_players(matches=None):
    """ATP + WTA players with prefixed ids. Players that appear only in the match files
    are added using the name/hand/ioc found there."""
    frames = []
    for tour, rel in [("ATP", "atp/atp_players.csv"), ("WTA", "wta/wta_players.csv")]:
        p = pd.read_csv(os.path.join(RAW_DIR, rel), dtype=str)
        p["player_id"] = tour[0] + p["player_id"]
        p["tour"] = tour
        p["name"] = (p["name_first"].fillna("") + " " + p["name_last"].fillna("")).str.strip()
        frames.append(p)
    p = pd.concat(frames, ignore_index=True).drop_duplicates("player_id")
    if matches is not None:
        extra = []
        for side in ("winner", "loser"):
            e = matches[[f"{side}_id", "tour", f"{side}_name", f"{side}_hand", f"{side}_ioc"]]
            e.columns = ["player_id", "tour", "name", "hand", "ioc"]
            extra.append(e)
        extra = pd.concat(extra).drop_duplicates("player_id")
        extra = extra[~extra["player_id"].isin(p["player_id"])]
        p = pd.concat([p, extra], ignore_index=True)
    p["hand"] = p["hand"].where(p["hand"].isin(["R", "L"]), "U")
    p["ioc"] = p["ioc"].fillna("UNK")
    p["name"] = p["name"].fillna("").str.replace(",", " ", regex=False)
    return p[PLAYER_COLUMNS]


_SET_RE = re.compile(r"(\d+)-(\d+)")


def games_per_set(score):
    """'6-4 7-6(4) 3-6 RET' -> [10, 13, 9]; tie-break points are ignored, a match
    tie-break like '[10-8]' counts as one game."""
    out = []
    for tok in str(score).split():
        if tok.startswith("["):  # match tie-break, e.g. [10-8]: count it as one game
            out.append(1)
            continue
        mm = _SET_RE.fullmatch(re.sub(r"\(.*?\)", "", tok))
        if mm:
            g = int(mm.group(1)) + int(mm.group(2))
            if 0 < g <= 60:
                out.append(g)
    return out
