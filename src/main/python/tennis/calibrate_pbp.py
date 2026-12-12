"""Compute the parameters of the synthetic point columns from the real Grand Slam
point-by-point data (slam_pointbypoint/*-points.csv, 2011-2024) and save them to
calibration.json.

Notes on the raw columns:
- PointServer (1/2) is who serves; ServeNumber (1/2) is the serve number (1st/2nd);
  ServeIndicator is NOT the serve number (it is ~50/50 between 1 and 2).
- match_id ends with 1xxx for men (ATP) and 2xxx for women (WTA).
- Forced errors are tagged only in 2011: here a rally point that is neither a winner nor an
  unforced error is counted as a forced error.
- Speed_KMH = 0 and RallyCount = 0 on rally points mean "not recorded".

Usage: python calibrate_pbp.py
"""
import glob
import json
import os

import numpy as np
import pandas as pd

from common import CALIBRATION_FILE, RAW_DIR

SLAM_SURFACE = {"ausopen": "Hard", "usopen": "Hard", "frenchopen": "Clay", "wimbledon": "Grass"}
COLS = ["match_id", "PointServer", "PointWinner", "ServeNumber", "Speed_KMH", "RallyCount",
        "ServeWidth", "P1Ace", "P2Ace", "P1DoubleFault", "P2DoubleFault", "P1Winner", "P2Winner",
        "P1UnfErr", "P2UnfErr", "WinnerShotType", "P1NetPoint", "P2NetPoint"]
WIDTH_TO_DIRECTION = {"W": "W", "BW": "B", "B": "B", "BC": "B", "C": "T"}


def load_points():
    frames = []
    for f in sorted(glob.glob(os.path.join(RAW_DIR, "slam_pointbypoint", "*-points.csv"))):
        slam = os.path.basename(f).split("-")[1]
        d = pd.read_csv(f, usecols=lambda c: c in COLS, dtype={"match_id": str}, low_memory=False)
        d["surface"] = SLAM_SURFACE[slam]
        d["file"] = os.path.basename(f)
        frames.append(d)
    d = pd.concat(frames, ignore_index=True)
    for c in ["ServeWidth", "WinnerShotType", "P1NetPoint", "P2NetPoint"]:
        if c not in d:
            d[c] = np.nan
    d = d[d["PointServer"].isin([1, 2]) & d["PointWinner"].isin([1, 2])].copy()
    num = pd.to_numeric(d["match_id"].str.split("-").str[-1], errors="coerce")
    d["tour"] = np.where(num < 2000, "ATP", "WTA")

    s1, w1 = d["PointServer"] == 1, d["PointWinner"] == 1
    flag = lambda a, b, first: np.where(first, d[a] == 1, d[b] == 1)
    d["ace"] = flag("P1Ace", "P2Ace", s1)
    d["df"] = flag("P1DoubleFault", "P2DoubleFault", s1)
    d["server_won"] = d["PointServer"] == d["PointWinner"]
    d["winner"] = flag("P1Winner", "P2Winner", w1)          # hit by the point winner
    d["ue"] = flag("P1UnfErr", "P2UnfErr", ~w1)              # made by the point loser
    d["end"] = np.select([d["ace"], d["df"], d["winner"], d["ue"]],
                         ["ACE", "DOUBLE_FAULT", "WINNER", "UNFORCED_ERROR"], "FORCED_ERROR")
    d["serve_number"] = np.where(d["df"], 2, d["ServeNumber"])
    d["direction"] = d["ServeWidth"].map(WIDTH_TO_DIRECTION)
    d["net"] = (d["P1NetPoint"] == 1) | (d["P2NetPoint"] == 1)
    d["net_known"] = d["P1NetPoint"].notna()
    return d


def main():
    d = load_points()
    print(f"{len(d):,} real Slam points ({d['file'].nunique()} files)")
    cal = {"source": "slam_pointbypoint 2011-2024", "tours": {}}
    for tour, t in d.groupby("tour"):
        c = {}
        # Serve speed (km/h), by serve number, aces separately.
        sp = t[(t["Speed_KMH"] > 0) & t["serve_number"].isin([1, 2]) & ~t["df"]]
        c["speed"] = {
            "first": [round(sp.loc[(sp.serve_number == 1) & ~sp.ace, "Speed_KMH"].mean(), 1),
                      round(sp.loc[(sp.serve_number == 1) & ~sp.ace, "Speed_KMH"].std(), 1)],
            "first_ace": [round(sp.loc[(sp.serve_number == 1) & sp.ace, "Speed_KMH"].mean(), 1),
                          round(sp.loc[(sp.serve_number == 1) & sp.ace, "Speed_KMH"].std(), 1)],
            "second": [round(sp.loc[sp.serve_number == 2, "Speed_KMH"].mean(), 1),
                       round(sp.loc[sp.serve_number == 2, "Speed_KMH"].std(), 1)],
        }
        # Serve direction (W = wide, B = body, T = down the T), by serve number and ace.
        dr = t[t["direction"].notna() & t["serve_number"].isin([1, 2])]
        probs = lambda x: {k: round(v, 4) for k, v in
                           x["direction"].value_counts(normalize=True).reindex(["W", "B", "T"]).fillna(0).items()}
        c["direction"] = {"first": probs(dr[(dr.serve_number == 1) & ~dr.ace]),
                          "ace": probs(dr[dr.ace]),
                          "second": probs(dr[dr.serve_number == 2])}
        # How a rally point (no ace, no double fault) ends, by serve number and who won it.
        rp = t[~t["ace"] & ~t["df"] & t["serve_number"].isin([1, 2])]
        c["point_end"] = {}
        for (sn, won), g in rp.groupby(["serve_number", "server_won"]):
            vc = g["end"].value_counts(normalize=True)
            c["point_end"][f"{int(sn)}_{'won' if won else 'lost'}"] = {
                k: round(float(vc.get(k, 0)), 4) for k in ["WINNER", "FORCED_ERROR", "UNFORCED_ERROR"]}
        # Mean rally length (shots) of rally points, by surface and point end.
        rl = rp[rp["RallyCount"] > 0]
        c["rally_mean"] = {f"{s}_{e}": round(float(v), 2)
                           for (s, e), v in rl.groupby(["surface", "end"])["RallyCount"].mean().items()}
        # Forehand share of the winners (used for every point that ends with a shot).
        ws = t.loc[t["end"] == "WINNER", "WinnerShotType"]
        c["forehand_share"] = round(float((ws == "F").sum() / ws.isin(["F", "B"]).sum()), 4)
        # Share of rally points where a player came to the net, by surface.
        nk = rp[rp["net_known"]]
        c["net_point"] = {s: round(float(v), 4) for s, v in nk.groupby("surface")["net"].mean().items()}
        # Reference rates, used only by verify_points.py to compare real vs synthetic.
        c["reference"] = {
            "first_in": round(float((t.serve_number[t.serve_number.isin([1, 2])] == 1).mean()), 4),
            "ace": round(float(t.ace.mean()), 4),
            "double_fault": round(float(t.df.mean()), 4),
            "winner": round(float((t.end == "WINNER").mean()), 4),
            "unforced_error": round(float((t.end == "UNFORCED_ERROR").mean()), 4),
            "rally_mean": round(float(rl["RallyCount"].mean()), 2),
            "speed_first_mean": c["speed"]["first"][0],
            "forehand_share": c["forehand_share"],
            "net_point_rally": round(float(nk["net"].mean()), 4),
        }
        cal["tours"][tour] = c
    with open(CALIBRATION_FILE, "w") as f:
        json.dump(cal, f, indent=2)
    print(json.dumps(cal, indent=2))
    print(f"saved {CALIBRATION_FILE}")


if __name__ == "__main__":
    main()
