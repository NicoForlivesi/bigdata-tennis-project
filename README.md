# Big Data exam project – Tennis serve & surface analysis

Exam project for the Big Data course (University of Bologna, A.Y. 2026/27).

The infrastructure (Gradle build, Docker/DevContainer, AWS utilities) is taken from the
course lab repository, so local execution and AWS deployment work exactly as in the labs.
See `docs/spark-setup.md` and `docs/deploying-spark.md`.

## Data
- Source: Jeff Sackmann's tennis data (CC BY-NC-SA 4.0), mirror at
  https://github.com/Aneeshers/tennis-sackmann-archive
- `datasets/big/`: raw Sackmann data and the full generated dataset
- `datasets/sample/`: sample <= 10 MB for development

Tables: `matches` (real), `players` (real), `points` (synthetic, generated from the real
per-match serve statistics; ~52M rows, ~5.6 GB).

### Dataset
Raw input: singles matches 1990–2026 of all levels (ATP main tour, qualifying/challenger,
futures; WTA main tour, qualifying/ITF) and the ATP/WTA player lists. Only matches with
complete and consistent serve statistics are kept (~361k).

| table | content |
|---|---|
| `matches.csv` | match_id, tour, tourney_id, tourney_name, tourney_date, year (season), tourney_level, surface, round, best_of, winner_id, loser_id, score, real serve stats of both players (`w_`/`l_` ace, df, svpt, 1stIn, 1stWon, 2ndWon, SvGms) |
| `players.csv` | player_id, tour, name, hand (R/L/U), ioc |
| `points.csv` | match_id, set_no, game_no, point_no, server_id, receiver_id, serve_number, is_ace, is_double_fault, server_won, game_score, serve_speed_kmh, serve_direction, rally_count, point_end, last_shot, net_point, point_duration_s, timestamp |

Normalisation: player ids are prefixed with the tour (`A104925`, `W203281`) because ATP and
WTA ids collide; `match_id = <tour>-<tourney_id>-<match_num>` with `-2`, `-3`… on duplicates
(main draw and qualifying share tourney ids); surfaces are capitalised (`Unknown` if missing).

How `points.csv` is generated (`src/main/python/tennis/utils/generate_points.py`):
- **Real**: for every (match, server) the number of serve points, first serves in, points
  won on 1st/2nd serve, aces and double faults are exactly the real ones
  (`verify_points.py` re-aggregates the points and checks it).
- **Synthetic**: the order of the points (shuffled, then split into games with the real
  game rule and into sets proportionally to the real score), and the columns
  `serve_speed_kmh`, `serve_direction`, `rally_count`, `point_end` (WINNER / FORCED_ERROR /
  UNFORCED_ERROR for rally points; a WINNER is hit by the point winner, an error is made by
  the point loser), `last_shot`, `net_point`, `point_duration_s`, `timestamp`. Their
  distributions are calibrated on the real Grand Slam point-by-point data 2011–2024
  (`calibrate_pbp.py` → `calibration.json`) and modulated by deterministic per-player traits
  (serve power from the real career ace rate; aggressiveness and consistency). Analyses based
  on these columns therefore describe the generator model, not the real players.
- Deterministic: every random draw is seeded (crc32 of file/player ids).

Regenerate (≈ a few minutes, ~16 GB RAM with 8 workers):
```bash
cd src/main/python/tennis/utils
python calibrate_pbp.py      # optional, calibration.json is committed
python generate_points.py    # -> datasets/big/tennis/
python verify_points.py      # exactness + integrity + realism report
python make_sample.py        # -> datasets/sample/ (<= 10 MB)
python verify_points.py --dir ../../../../../datasets/sample
```

## Structure
- `src/main/python/tennis/` – development notebook, charts notebook
- `src/main/python/tennis/utils/` – synthetic points generator, sample builder, verification scripts
- `src/main/scala/tennis/` – Spark application (job 1 = non-optimized, job 2 = optimized)
- `history/` – Spark event logs (to be delivered)

## Setup
1. `aws/credentials-example` → copy to `aws/credentials` and fill it in (never commit it).
2. Set your bucket name in `src/main/scala/utils/Config.scala` (`s3bucketName`).
3. Build: `./gradlew` → `build/libs/TennisProject.jar`.
4. Local run: `spark-submit --class tennis.Tennis ./build/libs/TennisProject.jar local 1`

**Warning:** the JAR embeds `aws/credentials` (see `build.gradle`). Never commit it or
include it in the delivery ZIP.
