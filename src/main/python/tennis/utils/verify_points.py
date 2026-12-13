"""Verify a generated dataset (full or sample).

1. Exactness: re-aggregating points.csv by (match_id, server_id) must give back the real
   svpt / 1stIn / 1stWon / 2ndWon / ace / df of matches.csv for BOTH players of EVERY match.
2. Integrity: server/receiver are the two players of the match, point_no runs 1..N,
   is_ace / is_double_fault agree with point_end, every player id exists in players.csv.
3. Realism: synthetic rates per tour compared with the real Grand Slam point-by-point data
   (reference values stored in calibration.json by calibrate_pbp.py).

Usage: python verify_points.py [--dir datasets/big/tennis]
Exit code 1 if any exactness/integrity check fails.
"""
import argparse
import json
import os
import sys
import time

import numpy as np
import pandas as pd

from common import CALIBRATION_FILE, OUT_DIR

USECOLS = ["match_id", "point_no", "server_id", "receiver_id", "serve_number", "is_ace",
           "is_double_fault", "server_won", "serve_speed_kmh", "rally_count", "point_end",
           "last_shot", "net_point"]
STAT_MAP = {"svpt": "svpt", "1stIn": "first_in", "1stWon": "first_won", "2ndWon": "second_won",
            "ace": "ace", "df": "df"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=OUT_DIR)
    ap.add_argument("--chunksize", type=int, default=4_000_000)
    args = ap.parse_args()
    t0 = time.time()

    matches = pd.read_csv(os.path.join(args.dir, "matches.csv"), dtype={"tourney_id": str})
    players = pd.read_csv(os.path.join(args.dir, "players.csv"))
    pair = matches.set_index("match_id")[["winner_id", "loser_id"]]
    known_players = set(players["player_id"])

    errors = []
    partial, max_pt, tallies = [], [], []
    n_rows = 0
    reader = pd.read_csv(os.path.join(args.dir, "points.csv"), usecols=USECOLS,
                         chunksize=args.chunksize, keep_default_na=False)
    for chunk in reader:
        n_rows += len(chunk)
        c = chunk
        first = c["serve_number"] == 1
        won = c["server_won"] == 1
        c = c.assign(svpt=1, first_in=first.astype(int), first_won=(first & won).astype(int),
                     second_won=(~first & won).astype(int), ace=c["is_ace"], df=c["is_double_fault"])
        partial.append(c.groupby(["match_id", "server_id"])[list(STAT_MAP.values())].sum())
        max_pt.append(c.groupby("match_id")["point_no"].agg(["max", "count"]))

        # Integrity checks on the chunk.
        wl = pair.reindex(c["match_id"]).to_numpy()
        ok_pair = ((c["server_id"].to_numpy() == wl[:, 0]) & (c["receiver_id"].to_numpy() == wl[:, 1])) | \
                  ((c["server_id"].to_numpy() == wl[:, 1]) & (c["receiver_id"].to_numpy() == wl[:, 0]))
        if not ok_pair.all():
            errors.append(f"{(~ok_pair).sum()} points with server/receiver not matching the match")
        bad_end = ((c["is_ace"] == 1) != (c["point_end"] == "ACE")) | \
                  ((c["is_double_fault"] == 1) != (c["point_end"] == "DOUBLE_FAULT")) | \
                  ((c["is_double_fault"] == 1) & (c["serve_number"] != 2))
        if bad_end.any():
            errors.append(f"{bad_end.sum()} points with inconsistent is_ace/is_double_fault/point_end")
        unknown = set(c["server_id"].unique()) - known_players
        if unknown:
            errors.append(f"{len(unknown)} server ids not in players.csv")

        # Tallies for the realism report.
        tour = c["match_id"].str[:3]
        rally_pt = ~c["point_end"].isin(["ACE", "DOUBLE_FAULT"])
        t = pd.DataFrame({
            "tour": tour, "n": 1, "first_in": first.astype(int), "ace": c["is_ace"],
            "df": c["is_double_fault"], "winner": (c["point_end"] == "WINNER").astype(int),
            "ue": (c["point_end"] == "UNFORCED_ERROR").astype(int),
            "rally_pt": rally_pt.astype(int), "rally_sum": c["rally_count"].where(rally_pt, 0),
            "speed1_n": (first & (c["is_ace"] == 0)).astype(int),
            "speed1_sum": c["serve_speed_kmh"].where(first & (c["is_ace"] == 0), 0),
            "fh": (c["last_shot"] == "FOREHAND").astype(int) * (c["point_end"] == "WINNER"),
            "fh_n": (c["point_end"] == "WINNER").astype(int),
            "net": c["net_point"].where(rally_pt, 0),
        })
        tallies.append(t.groupby("tour").sum())
        print(f"\r  read {n_rows:,} points  [{time.time() - t0:.0f}s]", end="", flush=True)
    print()

    # 1) Exactness.
    got = pd.concat(partial).groupby(level=[0, 1]).sum()
    exp = []
    for side, pid in (("w", "winner_id"), ("l", "loser_id")):
        e = matches[["match_id", pid] + [f"{side}_{k}" for k in STAT_MAP]].copy()
        e.columns = ["match_id", "server_id"] + list(STAT_MAP.values())
        exp.append(e)
    exp = pd.concat(exp).set_index(["match_id", "server_id"]).sort_index()
    got = got.reindex(exp.index)
    missing = got["svpt"].isna().sum()
    mismatch = (got.fillna(-1).astype(int) != exp).any(axis=1).sum()
    extra = len(pd.concat(partial).groupby(level=[0, 1]).size()) - (len(exp) - missing)
    print(f"exactness: {len(exp):,} (match, server) pairs, {mismatch:,} mismatching, "
          f"{missing:,} missing, {extra:,} unexpected")
    if mismatch or missing or extra:
        errors.append("re-aggregated serve stats differ from matches.csv")
    pts = pd.concat(max_pt).groupby(level=0).agg({"max": "max", "count": "sum"})
    if (pts["max"] != pts["count"]).any():
        errors.append(f"{(pts['max'] != pts['count']).sum()} matches with point_no not 1..N")
    if not matches["match_id"].is_unique:
        errors.append("duplicate match_id in matches.csv")

    # 3) Realism report.
    tal = pd.concat(tallies).groupby(level=0).sum()
    ref = json.load(open(CALIBRATION_FILE))["tours"]
    rows = []
    for tour, r in tal.iterrows():
        syn = {"first_in": r.first_in / r.n, "ace": r.ace / r.n, "double_fault": r.df / r.n,
               "winner": r.winner / r.n, "unforced_error": r.ue / r.n,
               "rally_mean": r.rally_sum / r.rally_pt, "speed_first_mean": r.speed1_sum / r.speed1_n,
               "forehand_share": r.fh / r.fh_n, "net_point_rally": r.net / r.rally_pt}
        for k, v in syn.items():
            rows.append({"tour": tour, "metric": k, "synthetic": round(v, 4),
                         "real_slams": ref.get(tour, {}).get("reference", {}).get(k, np.nan)})
    print("\nrealism (synthetic = all points of the dataset, real = Grand Slam pbp 2011-2024):")
    print(pd.DataFrame(rows).to_string(index=False))
    print("note: first_in/ace/double_fault come from the REAL match statistics of all levels; "
          "the others are generated from the calibration.")

    print(f"\npoints: {n_rows:,}  matches: {len(matches):,}  players: {len(players):,}  "
          f"[{time.time() - t0:.0f}s]")
    if errors:
        print("FAILED:\n  " + "\n  ".join(errors))
        sys.exit(1)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
