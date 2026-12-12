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
per-match serve statistics; ~52M rows, 5–6 GB).

## Structure
- `src/main/python/tennis/` – synthetic points generator, development notebook, charts notebook
- `src/main/scala/tennis/` – Spark application (job 1 = non-optimized, job 2 = optimized)
- `history/` – Spark event logs (to be delivered)

## Setup
1. `aws/credentials-example` → copy to `aws/credentials` and fill it in (never commit it).
2. Set your bucket name in `src/main/scala/utils/Config.scala` (`s3bucketName`).
3. Build: `./gradlew` → `build/libs/TennisProject.jar`.
4. Local run: `spark-submit --class tennis.Tennis ./build/libs/TennisProject.jar local 1`

**Warning:** the JAR embeds `aws/credentials` (see `build.gradle`). Never commit it or
include it in the delivery ZIP.
