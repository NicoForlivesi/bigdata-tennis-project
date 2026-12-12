"""Build the development sample (<= 10 MB) in datasets/sample/ from the full dataset.

Matches: season 2019, top levels (Grand Slams, ATP Masters 1000, WTA Premier Mandatory),
so that clay, grass and hard courts are all present. They are picked in a deterministic
pseudo-random order (crc32 of match_id) until points.csv reaches the size budget.
The three tables are consistent: points of the selected matches, players of those matches.

Usage: python make_sample.py [--budget-mb 8]   (then: python verify_points.py --dir datasets/sample)
"""
import argparse
import os
import zlib

import pandas as pd

from common import OUT_DIR, SAMPLE_DIR

SEASON = 2019
LEVELS = ["G", "M", "PM"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default=OUT_DIR)
    ap.add_argument("--dst", default=SAMPLE_DIR)
    ap.add_argument("--budget-mb", type=float, default=8.0, help="target size of points.csv")
    args = ap.parse_args()

    matches = pd.read_csv(os.path.join(args.src, "matches.csv"), dtype=str, keep_default_na=False)
    points_path = os.path.join(args.src, "points.csv")
    bytes_per_point = os.path.getsize(points_path) / (
        matches["w_svpt"].astype(int).sum() + matches["l_svpt"].astype(int).sum())

    cand = matches[(matches["year"] == str(SEASON)) & matches["tourney_level"].isin(LEVELS)].copy()
    cand["h"] = [zlib.crc32(m.encode()) for m in cand["match_id"]]
    cand = cand.sort_values("h")
    est = (cand["w_svpt"].astype(int) + cand["l_svpt"].astype(int)).cumsum() * bytes_per_point
    chosen = cand[est <= args.budget_mb * 1e6]
    ids = set(chosen["match_id"])

    os.makedirs(args.dst, exist_ok=True)
    out_m = matches[matches["match_id"].isin(ids)]          # keep the original order
    out_m.to_csv(os.path.join(args.dst, "matches.csv"), index=False)
    players = pd.read_csv(os.path.join(args.src, "players.csv"), dtype=str, keep_default_na=False)
    used = set(out_m["winner_id"]) | set(out_m["loser_id"])
    players[players["player_id"].isin(used)].to_csv(os.path.join(args.dst, "players.csv"), index=False)

    n = 0
    with open(os.path.join(args.dst, "points.csv"), "w") as fo:
        with open(points_path) as fi:
            fo.write(fi.readline())                          # header
            for line in fi:
                if line[:line.index(",")] in ids:
                    fo.write(line)
                    n += 1

    sizes = {f: os.path.getsize(os.path.join(args.dst, f)) for f in ("matches.csv", "players.csv", "points.csv")}
    print(f"sample: {len(out_m)} matches "
          f"({out_m.groupby(['tour', 'surface']).size().to_dict()}), {len(used)} players, {n:,} points")
    for f, s in sizes.items():
        print(f"  {f}: {s / 1e6:.2f} MB")
    print(f"  total: {sum(sizes.values()) / 1e6:.2f} MB")
    assert sum(sizes.values()) <= 10e6, "sample larger than 10 MB"


if __name__ == "__main__":
    main()
