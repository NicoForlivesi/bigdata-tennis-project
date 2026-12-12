"""Generate the full dataset in datasets/big/tennis/: matches.csv, players.csv (real data,
normalised) and points.csv (synthetic, one row per serve point).

For each match with complete and consistent serve statistics, and for each player as server
(svpt, 1stIn, 1stWon, 2ndWon, ace, df), the generator builds exactly
  ace                      points: 1st serve, ace, won
  1stWon - ace             points: 1st serve, won
  1stIn - 1stWon           points: 1st serve, lost
  2ndWon                   points: 2nd serve, won
  svpt - 1stIn - df - 2ndWon points: 2nd serve, lost
  df                       points: double fault, lost
so re-aggregating the points by (match, server) gives back the real totals exactly.
Only the ORDER of the points is synthetic: each server's points are shuffled and split into
games with the real game rule (first to 4 points, 2 clear); games alternate between the two
servers and are split into sets proportionally to the real score.

The other columns (serve speed, direction, rally length, how the point ended, last shot,
net point, duration, timestamp) are synthetic, drawn from distributions calibrated on the real Grand Slam point-by-point data
(see calibrate_pbp.py) and modulated by deterministic per-player traits:
- serve power: from the player's real career ace rate (faster serves);
- aggressiveness: ace rate + random component (more winners, slightly more unforced errors,
  more net points);
- consistency: random component (fewer unforced errors).
Every random draw comes from generators seeded with crc32 of the file/player id, so the
output is fully deterministic.

Usage: python generate_points.py [--limit-files N] [--workers W] [--out DIR]
"""
import argparse
import json
import os
import shutil
import time
import zlib
from collections import Counter
from multiprocessing import Pool

import numpy as np
import pandas as pd

from common import (CALIBRATION_FILE, MATCH_COLUMNS, OUT_DIR, STATS, games_per_set,
                    load_matches, load_players)

POINT_COLUMNS = ["match_id", "set_no", "game_no", "point_no", "server_id", "receiver_id",
                 "serve_number", "is_ace", "is_double_fault", "server_won", "game_score",
                 "serve_speed_kmh", "serve_direction", "rally_count", "point_end", "last_shot", "net_point", "point_duration_s",
                 "timestamp"]

# Point type codes.
ACE, FIRST_WON, FIRST_LOST, SECOND_WON, SECOND_LOST, DOUBLE_FAULT = range(6)
SERVER_WON = np.array([1, 1, 0, 1, 0, 0], dtype=np.int8)
SERVE_NUMBER = np.array([1, 1, 1, 2, 2, 2], dtype=np.int8)

LABEL = ["0", "15", "30", "40"]
ROUND_DAY = {"Q1": -3, "Q2": -2, "Q3": -1, "Q4": -1, "R128": 0, "R64": 2, "R32": 3, "R16": 4,
             "QF": 5, "SF": 6, "F": 7, "BR": 6, "ER": 0}
END_NAMES = np.array(["ACE", "DOUBLE_FAULT", "WINNER", "FORCED_ERROR", "UNFORCED_ERROR"])
DIRECTIONS = np.array(["W", "B", "T"])

# Effect sizes of the player traits.
SPEED_PER_POWER = {"ATP": 4.0, "WTA": 3.5}   # km/h per standard deviation of ace rate
WINNER_PER_AGGR = 0.35
UE_PER_AGGR = 0.15
UE_PER_CONSISTENCY = -0.35
NET_PER_AGGR = 0.30

# Globals shared with the worker processes (inherited through fork).
G_MATCHES = None
G_TRAITS = None
G_CAL = None


def score_label(s, r):
    if s >= 3 and r >= 3:
        return "40-40" if s == r else ("AD-40" if s > r else "40-AD")
    return LABEL[s] + "-" + LABEL[r]


# All the scores reachable before a point (deuce states are normalised to 3-3, 4-3, 3-4).
SCORE_LABELS = {(s, r): score_label(s, r) for s in range(5) for r in range(5)
                if max(s, r) <= 3 or (min(s, r) >= 3 and abs(s - r) <= 1)}


def split_games(codes):
    """Split a server's point sequence into games with the real game rule.
    Returns a list of games, each a list of (code, score_before) tuples."""
    games, cur, s, r = [], [], 0, 0
    for c in codes:
        cur.append((c, SCORE_LABELS[(s, r)]))
        if SERVER_WON[c]:
            s += 1
        else:
            r += 1
        if (s >= 4 or r >= 4) and abs(s - r) >= 2:
            games.append(cur)
            cur, s, r = [], 0, 0
        elif s == r == 4:                                  # back to deuce
            s = r = 3
    if cur:
        games.append(cur)
    return games


def player_traits(valid):
    """Deterministic traits per player: (serve_power, aggressiveness, consistency)."""
    rows = []
    for side in ("w", "l"):
        rows.append(pd.DataFrame({"player_id": valid[f"{'winner' if side == 'w' else 'loser'}_id"],
                                  "tour": valid["tour"], "ace": valid[f"{side}_ace"],
                                  "svpt": valid[f"{side}_svpt"]}))
    t = pd.concat(rows).groupby(["player_id", "tour"], as_index=False)[["ace", "svpt"]].sum()
    traits = {}
    for tour, g in t.groupby("tour"):
        prior = g["ace"].sum() / g["svpt"].sum()
        rate = (g["ace"] + 500 * prior) / (g["svpt"] + 500)          # shrink small samples
        z = ((rate - rate.mean()) / rate.std()).clip(-2.5, 2.5)
        for pid, zp in zip(g["player_id"], z):
            rng = np.random.default_rng(zlib.crc32(pid.encode()))
            h1, h2 = rng.standard_normal(2)
            traits[pid] = (float(zp), float(0.6 * zp + 0.8 * h1), float(h2))
    return traits


def generate_file(task):
    """Generate the points of the matches of one raw file; write them to a part file."""
    file_idx, part_path = task
    m = G_MATCHES[G_MATCHES["file_idx"] == file_idx]
    if m.empty:
        return file_idx, 0
    rng = np.random.default_rng(zlib.crc32(m["source_file"].iloc[0].encode()))

    # 1) Point order, games, sets (python loop: it needs the game rule).
    p_match, p_set, p_game, p_point, p_srv_w, p_code, p_score, p_break = ([] for _ in range(8))
    m_start = []
    for mi, row in enumerate(m.itertuples(index=False)):
        seqs = []
        for side in ("w", "l"):
            svpt, fin, fwon = int(getattr(row, f"{side}_svpt")), int(getattr(row, f"{side}_1stIn")), int(getattr(row, f"{side}_1stWon"))
            swon, ace, df = int(getattr(row, f"{side}_2ndWon")), int(getattr(row, f"{side}_ace")), int(getattr(row, f"{side}_df"))
            counts = [ace, fwon - ace, fin - fwon, swon, svpt - fin - df - swon, df]
            codes = np.repeat(np.arange(6, dtype=np.int8), counts)
            seqs.append(split_games(rng.permutation(codes).tolist()))
        # Alternate service games; leftovers of the longer list go at the end.
        first = int(rng.integers(2))
        order = []
        a, b = seqs[first], seqs[1 - first]
        for i in range(max(len(a), len(b))):
            if i < len(a):
                order.append((first, a[i]))
            if i < len(b):
                order.append((1 - first, b[i]))
        # Sets: proportional to the real games per set.
        gps = games_per_set(row.score) or [10] * max(1, round(len(order) / 10))
        bounds = np.cumsum(gps) / sum(gps) * len(order)
        point_no = 0
        prev_set, game_in_set = 1, 0
        for gi, (srv, game) in enumerate(order):
            set_no = min(int(np.searchsorted(bounds, gi, side="right")) + 1, len(gps))
            if set_no != prev_set:
                brk, game_in_set, prev_set = 120, 0, set_no
            else:
                brk = 90 if game_in_set % 2 == 1 else 0       # changeover after odd games
            game_in_set += 1
            for k, (code, score) in enumerate(game):
                point_no += 1
                p_match.append(mi)
                p_set.append(set_no)
                p_game.append(game_in_set)
                p_point.append(point_no)
                p_srv_w.append(srv == 0)
                p_code.append(code)
                p_score.append(score)
                p_break.append(brk if k == 0 and gi > 0 else 0)
        m_start.append(ROUND_DAY.get(row.round, int(rng.integers(0, 5))))

    n = len(p_code)
    match_idx = np.array(p_match, dtype=np.int64)
    code = np.array(p_code, dtype=np.int8)
    srv_is_w = np.array(p_srv_w, dtype=bool)
    winner_ids, loser_ids = m["winner_id"].to_numpy(), m["loser_id"].to_numpy()
    server = np.where(srv_is_w, winner_ids[match_idx], loser_ids[match_idx])
    receiver = np.where(srv_is_w, loser_ids[match_idx], winner_ids[match_idx])
    tour = m["tour"].iloc[0]
    cal = G_CAL["tours"][tour]
    surface = m["surface"].to_numpy()[match_idx]
    serve_number = SERVE_NUMBER[code]
    server_won = SERVER_WON[code]
    tr_srv = np.array([G_TRAITS[p] for p in server])          # (n, 3)
    tr_rcv = np.array([G_TRAITS[p] for p in receiver])

    # 2) Serve speed.
    mu, sd = np.empty(n), np.empty(n)
    for key, mask in (("first_ace", code == ACE), ("first", (code == FIRST_WON) | (code == FIRST_LOST)),
                      ("second", code >= SECOND_WON)):
        mu[mask], sd[mask] = cal["speed"][key]
    speed = mu + SPEED_PER_POWER[tour] * tr_srv[:, 0] + sd * rng.standard_normal(n)
    speed = np.clip(np.rint(speed), 80, 260).astype(np.int16)

    # 3) Serve direction (none on double faults).
    direction = np.full(n, "", dtype=object)
    u = rng.random(n)
    for key, mask in (("ace", code == ACE), ("first", (code == FIRST_WON) | (code == FIRST_LOST)),
                      ("second", (code == SECOND_WON) | (code == SECOND_LOST))):
        cp = np.cumsum([cal["direction"][key][d] for d in DIRECTIONS])
        direction[mask] = DIRECTIONS[np.minimum(np.searchsorted(cp / cp[-1], u[mask]), 2)]

    # 4) How the point ended: 0 ACE, 1 DOUBLE_FAULT, 2 WINNER, 3 FORCED, 4 UNFORCED.
    end = np.where(code == ACE, 0, 1).astype(np.int8)
    rally_pt = (code != ACE) & (code != DOUBLE_FAULT)
    probs = np.zeros((n, 3))
    for sn in (1, 2):
        for won in (0, 1):
            mask = rally_pt & (serve_number == sn) & (server_won == won)
            pe = cal["point_end"][f"{sn}_{'won' if won else 'lost'}"]
            probs[mask] = [pe["WINNER"], pe["FORCED_ERROR"], pe["UNFORCED_ERROR"]]
    tr_pw = np.where(server_won[:, None] == 1, tr_srv, tr_rcv)   # point winner traits
    tr_pl = np.where(server_won[:, None] == 1, tr_rcv, tr_srv)   # point loser traits
    probs[:, 0] *= np.exp(WINNER_PER_AGGR * tr_pw[:, 1])
    probs[:, 2] *= np.exp(UE_PER_AGGR * tr_pl[:, 1] + UE_PER_CONSISTENCY * tr_pl[:, 2])
    cp = np.cumsum(probs, axis=1)
    u = rng.random(n) * cp[:, 2]
    pick = (u[:, None] >= cp[:, :2]).sum(axis=1)
    end[rally_pt] = 2 + pick[rally_pt]

    # 5) Rally length (shots): 1 for aces, 0 for double faults, geometric otherwise.
    rally = np.where(code == ACE, 1, 0).astype(np.int16)
    surf_key = np.where(np.isin(surface, ["Clay", "Grass"]), surface, "Hard")
    mean = np.ones(n)
    for s in ("Clay", "Grass", "Hard"):
        for e, en in ((2, "WINNER"), (3, "FORCED_ERROR"), (4, "UNFORCED_ERROR")):
            mean[(surf_key == s) & (end == e)] = cal["rally_mean"][f"{s}_{en}"]
    rally[rally_pt] = rng.geometric(1.0 / mean[rally_pt])

    # 6) Last shot (FOREHAND/BACKHAND, of the player who hit the winner or made the error)
    #    and net point (someone came to the net; more likely for aggressive players).
    shot = np.where(rng.random(n) < cal["forehand_share"], "FOREHAND", "BACKHAND").astype(object)
    shot[~rally_pt] = ""
    net_base = np.array([cal["net_point"][s] for s in ("Clay", "Grass", "Hard")])
    p_net = net_base[np.searchsorted(["Clay", "Grass", "Hard"], surf_key)]
    p_net = p_net * np.exp(NET_PER_AGGR * (tr_srv[:, 1] + tr_rcv[:, 1]) / 2)
    net = (rally_pt & (rally >= 2) & (rng.random(n) < p_net)).astype(np.int8)

    # 7) Timestamp: match start + cumulative point durations and breaks.
    m_days = np.array(m_start, dtype="timedelta64[D]")
    dates = pd.to_datetime(m["tourney_date"], format="%Y%m%d").to_numpy().astype("datetime64[s]")
    start = dates + m_days + rng.integers(10 * 3600, 18 * 3600, len(m)).astype("timedelta64[s]")
    duration = 15 + 3 * rally.astype(np.int64) + rng.integers(0, 11, n)
    elapsed = np.cumsum(duration + np.array(p_break, dtype=np.int64)) - duration
    first_pt = np.r_[0, np.flatnonzero(np.diff(match_idx)) + 1]
    elapsed -= np.repeat(elapsed[first_pt], np.diff(np.r_[first_pt, n]))
    ts = (start[match_idx] + elapsed.astype("timedelta64[s]")).astype(str)

    out = pd.DataFrame({
        "match_id": m["match_id"].to_numpy()[match_idx], "set_no": p_set, "game_no": p_game,
        "point_no": p_point, "server_id": server, "receiver_id": receiver,
        "serve_number": serve_number, "is_ace": (code == ACE).astype(np.int8),
        "is_double_fault": (code == DOUBLE_FAULT).astype(np.int8), "server_won": server_won,
        "game_score": p_score, "serve_speed_kmh": speed, "serve_direction": direction,
        "rally_count": rally, "point_end": END_NAMES[end], "last_shot": shot,
        "net_point": net, "point_duration_s": duration, "timestamp": ts,
    })
    out.to_csv(part_path, header=False, index=False)
    return file_idx, n


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=OUT_DIR)
    ap.add_argument("--limit-files", type=int, default=None,
                    help="only the first N raw files, taken evenly over the list (size test)")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 2))
    args = ap.parse_args()
    global G_MATCHES, G_TRAITS, G_CAL
    t0 = time.time()

    m = load_matches()
    valid = m[m["valid_reason"] == ""].copy()
    skipped = m.loc[m["valid_reason"] != "", "valid_reason"].value_counts()
    print(f"raw matches: {len(m):,}  usable: {len(valid):,}  skipped: {len(m) - len(valid):,}")
    for reason, cnt in skipped.items():
        print(f"  skipped {reason:>16}: {cnt:,}")
    for c in [f"{s}_{c}" for s in ("w", "l") for c in STATS]:
        valid[c] = valid[c].astype("Int64")

    G_CAL = json.load(open(CALIBRATION_FILE))
    G_TRAITS = player_traits(valid)
    G_MATCHES = valid

    os.makedirs(args.out, exist_ok=True)
    valid[MATCH_COLUMNS].to_csv(os.path.join(args.out, "matches.csv"), index=False)
    players = load_players(m)
    used = set(valid["winner_id"]) | set(valid["loser_id"])
    players[players["player_id"].isin(used)].to_csv(os.path.join(args.out, "players.csv"), index=False)
    print(f"matches.csv and players.csv written ({len(used):,} players)  [{time.time() - t0:.0f}s]")

    files = sorted(valid["file_idx"].unique())
    if args.limit_files:
        files = files[::max(1, len(files) // args.limit_files)][:args.limit_files]
    parts_dir = os.path.join(args.out, "points_parts")
    shutil.rmtree(parts_dir, ignore_errors=True)
    os.makedirs(parts_dir)
    tasks = [(int(f), os.path.join(parts_dir, f"part-{int(f):04d}.csv")) for f in files]
    total = 0
    with Pool(args.workers) as pool:
        for i, (_, n) in enumerate(pool.imap_unordered(generate_file, tasks), 1):
            total += n
            print(f"\r  files {i}/{len(tasks)}  points {total:,}  [{time.time() - t0:.0f}s]", end="", flush=True)
    print()

    points_path = os.path.join(args.out, "points.csv")
    with open(points_path, "wb") as fo:
        fo.write((",".join(POINT_COLUMNS) + "\n").encode())
        for _, part in tasks:
            if os.path.exists(part):
                with open(part, "rb") as fi:
                    shutil.copyfileobj(fi, fo, 16 * 1024 * 1024)
    shutil.rmtree(parts_dir)

    size = os.path.getsize(points_path)
    print(f"points.csv: {total:,} rows, {size / 1e9:.2f} GB ({size / max(total, 1):.1f} bytes/row)")
    for f in ("matches.csv", "players.csv"):
        print(f"{f}: {os.path.getsize(os.path.join(args.out, f)) / 1e6:.1f} MB")
    print(f"done in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
