package tennis

import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.{HashPartitioner, SparkConf}

/** Exam project main application.
 *
 *  Usage: spark-submit --class tennis.Tennis TennisProject.jar <local|remote|sharedRemote> <job> [sample|full]
 */
object Tennis {

  val path_to_full_dataset = "/datasets/big/tennis/"
  val path_to_sample_dataset = "/datasets/sample/"

  val file_points = "points.csv"
  val file_matches = "matches.csv"
  val file_players = "players.csv"

  // Outputs: /output/tennis/<sample|full>/job<N>/<output name>, so the versions can be compared
  val path_to_output = "/output/tennis/"
  val output_season = "season"
  val output_profile = "profile"

  // Surface profile (Output 2): same constants as the development notebook
  val SURFACES = Set("Hard", "Clay", "Grass")   // "Carpet" and "Unknown" only count in Output 1
  val MIN_GAP = 0.07
  val MIN_Z = 1.64

  // Number of partitions of every shuffle in job 2 (2 x the 12 executor cores of the
  // EMR multi-executor cluster: 4 executors x 3 cores; the notebook uses 8 = 2 x the 4 local cores)
  val num_partitions = 24

  /** Gap and z of the two-proportion z-test of the surface profile (same formula as gap_and_z in the notebook)
   *
   *  @param w wins on surface s
   *  @param n matches on surface s
   *  @param W total wins (Hard, Clay, Grass)
   *  @param N total matches (Hard, Clay, Grass)
   *  @return (gap, z); (0.0, 0.0) when there are no matches on the other surfaces or p is 0 or 1
   */
  def gapAndZ(w: Int, n: Int, W: Int, N: Int): (Double, Double) = {
    val p = W.toDouble / N
    if (N == n || p == 0 || p == 1) return (0.0, 0.0)
    val gap = w.toDouble / n - (W - w).toDouble / (N - n)
    val z = gap / math.sqrt(p * (1 - p) * (1.0 / n + 1.0 / (N - n)))
    (gap, z)
  }

  /** Percentage num/den rounded to 2 decimals, as round(100 * num / den, 2) in Python
   *  (exact binary value, ties to even), so the outputs match the ones of the notebook */
  def pct(num: Int, den: Int): Double = {
    new java.math.BigDecimal(100.0 * num / den).setScale(2, java.math.RoundingMode.HALF_EVEN).doubleValue
  }

  def main(args: Array[String]): Unit = {
    // Create a SparkConf object; the configuration settings you put here will override those given in the spark-submit
    val sparkConf = new SparkConf()
      .setAppName("Tennis job")
//      .set("spark.executor.memory", "4g")
//      .set("spark.executor.cores", "4")
//      .set("spark.executor.instances", "2")
    val spark = SparkSession.builder.config(sparkConf).getOrCreate()

    val sqlContext = spark.sqlContext // needed to save as CSV
    import sqlContext.implicits._

    if(args.length < 2){
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      println("The second parameter should indicate the job: "
        + "1 for the non-optimized version, "
        + "2 for the optimized version")
      println("The third (optional) parameter should indicate the dataset: \"sample\" or \"full\" (default)")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    var writeMode = deploymentMode
    if(deploymentMode == "sharedRemote"){
      writeMode = "remote"
    }
    val job = args(1)
    val dataset = if (args.length > 2) args(2) else "full"
    if (dataset != "sample" && dataset != "full") {
      println("Wrong dataset: use \"sample\" or \"full\"")
      return
    }
    val path_to_datasets = if (dataset == "sample") path_to_sample_dataset else path_to_full_dataset
    val path_output_job = path_to_output + dataset + "/job" + job + "/"
    val path_output_season = path_output_job + output_season
    val path_output_profile = path_output_job + output_profile

    // 20 on the full dataset; lowered to 2 on the sample (few matches per player), only to see all the classes
    val MIN_MATCHES = if (dataset == "full") 20 else 2

    // Initialize input
    val rddPoints = spark.sparkContext.
      textFile(Commons.getDatasetPath(deploymentMode, path_to_datasets + file_points)).
      flatMap(TennisParser.parsePointLine)
    // (matchId, serverId, receiverId, serveNumber, isAce, isDoubleFault, serverWon)
    val rddMatches = spark.sparkContext.
      textFile(Commons.getDatasetPath(deploymentMode, path_to_datasets + file_matches)).
      flatMap(TennisParser.parseMatchLine)
    // (matchId, tour, tourneyLevel, year, surface, winnerId, loserId)
    val rddPlayers = spark.sparkContext.
      textFile(Commons.getDatasetPath(deploymentMode, path_to_datasets + file_players)).
      flatMap(TennisParser.parsePlayerLine)
    // (playerId, tour, name, hand, ioc)

    val rddMatchesKV = rddMatches.map(x => (x._1, (x._4, x._5)))
    // (matchId, (year, surface))
    val rddPlayersKV = rddPlayers.map(x => (x._1, (x._3, x._4, x._2)))
    // (playerId, (name, hand, tour))

    if (job=="1"){
      // Non-optimized version: join of all the points with the matches, regular joins, default partitions, no cache

      val rddServe = rddPoints.
        map(x => (x._1, (x._2, 1, if (x._4 == 1) 1 else 0, x._7, x._5, x._6))).
        join(rddMatchesKV).
        map({case (_, ((s, p, f, w, a, d), (y, sf))) => ((s, y, sf), (p, f, w, a, d))}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2, v1._3+v2._3, v1._4+v2._4, v1._5+v2._5))
      // map => (matchId, (serverId, 1, firstIn, serverWon, isAce, isDoubleFault))
      // join => (matchId, ((serverId, 1, firstIn, serverWon, isAce, isDoubleFault), (year, surface)))
      // map => ((serverId, year, surface), (1, firstIn, serverWon, isAce, isDoubleFault))
      // reduceByKey => ((serverId, year, surface), (servePoints, firstIn, serveWon, aces, doubleFaults))

      val rddResults = rddMatches.
        flatMap(x => List(((x._6, x._4, x._5), (1, 1)), ((x._7, x._4, x._5), (1, 0)))).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2))
      // flatMap => ((winnerId, year, surface), (1, 1)) and ((loserId, year, surface), (1, 0))
      // reduceByKey => ((playerId, year, surface), (matches, wins))

      val rddSeason = rddServe.
        join(rddResults).
        map({case ((p, y, s), ((sp, fi, sw, a, d), (m, w))) => (p, y, s, m, w, sp, fi, sw, a, d)})
      // join => ((playerId, year, surface), ((servePoints, firstIn, serveWon, aces, doubleFaults), (matches, wins)))
      // map => (playerId, year, surface, matches, wins, servePoints, firstIn, serveWon, aces, doubleFaults)
      // rddSeason is used by both outputs

      // Output 1
      rddSeason.
        map({case (p, y, _, m, w, sp, fi, sw, a, d) => ((p, y), (m, w, sp, fi, sw, a, d))}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2, v1._3+v2._3, v1._4+v2._4, v1._5+v2._5, v1._6+v2._6, v1._7+v2._7)).
        map({case ((p, y), c) => (p, (y, c))}).
        join(rddPlayersKV).
        map({case (p, ((y, (m, w, sp, fi, sw, a, d)), (name, hand, tour))) =>
          ((m, p, y), (p, name, hand, tour, y, m, w, pct(w, m), sp, pct(fi, sp), pct(sw, sp), pct(a, sp), pct(d, sp)))}).
        coalesce(1).
        sortByKey(false).
        map(x => x._2).
        toDF("player_id", "name", "hand", "tour", "year", "matches", "wins", "win_pct",
          "serve_points", "first_in_pct", "serve_won_pct", "ace_pct", "df_pct").
        write.format("csv").option("header", "true").mode(SaveMode.Overwrite).
        save(Commons.getDatasetPath(writeMode, path_output_season))
      // map => ((playerId, year), (matches, wins, servePoints, firstIn, serveWon, aces, doubleFaults)) of one surface
      // reduceByKey => ((playerId, year), the same counts on all the surfaces)
      // map => (playerId, (year, counts))
      // join => (playerId, ((year, counts), (name, hand, tour)))
      // map => ((matches, playerId, year), (playerId, name, hand, tour, year, matches, wins, win_pct, servePoints, first_in_pct, serve_won_pct, ace_pct, df_pct))
      // coalesce => 1 partition; sortByKey(false) => sorted by matches descending (ties by playerId, year)
      // map => (playerId, name, hand, tour, year, matches, wins, win_pct, servePoints, first_in_pct, serve_won_pct, ace_pct, df_pct)

      // Output 2
      val rddCareer = rddSeason.
        filter(x => SURFACES.contains(x._3)).
        map(x => ((x._1, x._3), (x._5, x._4))).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2))
      // filter => only Hard, Clay, Grass
      // map => ((playerId, surface), (wins, matches)) of one season
      // reduceByKey => ((playerId, surface), (careerWins, careerMatches)) on that surface

      val rddCareerTotal = rddCareer.
        map({case ((p, _), c) => (p, c)}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2))
      // map => (playerId, (careerWins, careerMatches)) on one surface
      // reduceByKey => (playerId, (W, N)) on the three surfaces

      rddCareer.
        map({case ((p, s), (w, n)) => (p, (s, w, n))}).
        join(rddCareerTotal).
        map({case (p, ((s, w, n), (tw, tn))) => (p, (s, w, n, tw, tn))}).
        mapValues({case (s, w, n, tw, tn) => (s, w, n, tw, tn, gapAndZ(w, n, tw, tn))}).
        mapValues({case (s, _, n, tw, tn, (gap, z)) =>
          (if (n >= MIN_MATCHES && tn - n >= MIN_MATCHES && gap >= MIN_GAP && z >= MIN_Z) (z, s) else (0.0, ""),
            if (n >= MIN_MATCHES) 1 else 0, tw, tn)}).
        reduceByKey((v1,v2) => (if (v1._1._1 > v2._1._1 || (v1._1._1 == v2._1._1 && v1._1._2 >= v2._1._2)) v1._1 else v2._1,
          v1._2+v2._2, v1._3, v1._4)).
        mapValues({case ((_, s), enough, tw, tn) =>
          (tn, tw, if (s != "") s.toLowerCase + " specialist" else if (enough >= 2) "all-rounder" else "insufficient sample")}).
        join(rddPlayersKV).
        map({case (p, ((n, w, profile), (name, hand, tour))) => ((n, p), (p, name, hand, tour, n, w, pct(w, n), profile))}).
        coalesce(1).
        sortByKey(false).
        map(x => x._2).
        toDF("player_id", "name", "hand", "tour", "matches", "wins", "win_pct", "profile").
        write.format("csv").option("header", "true").mode(SaveMode.Overwrite).
        save(Commons.getDatasetPath(writeMode, path_output_profile))
      // map => (playerId, (surface, w, n))
      // join => (playerId, ((surface, w, n), (W, N)))
      // map => (playerId, (surface, w, n, W, N))
      // mapValues => (playerId, (surface, w, n, W, N, (gap, z)))
      // mapValues => (playerId, ((z, surface), enough, W, N)): (z, surface) only if the surface makes the player a specialist,
      //              (0.0, "") otherwise; enough = 1 if the player has at least MIN_MATCHES on the surface
      // reduceByKey => (playerId, (max (z, surface), number of surfaces with enough matches, W, N))
      // mapValues => (playerId, (N, W, profile))
      // join => (playerId, ((N, W, profile), (name, hand, tour)))
      // map => ((matches, playerId), (playerId, name, hand, tour, matches, wins, win_pct, profile))
      // coalesce => 1 partition; sortByKey(false) => sorted by matches descending (ties by playerId)
      // map => (playerId, name, hand, tour, matches, wins, win_pct, profile)
    }
    else if (job=="2"){
      // Optimized version: pre-aggregation of the points, broadcast of matches and players,
      // co-partitioned join, cache of the season RDD, num_partitions on every shuffle,
      // partitioner kept with mapValues (no shuffle before the best-surface reduceByKey)

      val bRddMatches = spark.sparkContext.broadcast(rddMatchesKV.collectAsMap())
      val bRddPlayers = spark.sparkContext.broadcast(rddPlayersKV.collectAsMap())
      // bRddMatches: matchId -> (year, surface)
      // bRddPlayers: playerId -> (name, hand, tour)

      val rddServe = rddPoints.
        map(x => ((x._1, x._2), (1, if (x._4 == 1) 1 else 0, x._7, x._5, x._6))).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2, v1._3+v2._3, v1._4+v2._4, v1._5+v2._5), num_partitions).
        map({case ((m, s), c) => (s, bRddMatches.value.get(m), c)}).
        filter(x => x._2.isDefined).
        map({case (s, ys, c) => ((s, ys.get._1, ys.get._2), c)}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2, v1._3+v2._3, v1._4+v2._4, v1._5+v2._5), num_partitions)
      // map => ((matchId, serverId), (1, firstIn, serverWon, isAce, isDoubleFault))
      // reduceByKey => ((matchId, serverId), (servePoints, firstIn, serveWon, aces, doubleFaults)) -> pre-aggregation
      // map => (serverId, Option((year, surface)), counts) -> broadcast lookup instead of the join
      // filter => only matches with known year and surface (as the join of job 1)
      // map => ((serverId, year, surface), counts)
      // reduceByKey => ((serverId, year, surface), (servePoints, firstIn, serveWon, aces, doubleFaults))

      val rddResults = rddMatches.
        flatMap(x => List(((x._6, x._4, x._5), (1, 1)), ((x._7, x._4, x._5), (1, 0)))).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2), num_partitions)
      // flatMap => ((winnerId, year, surface), (1, 1)) and ((loserId, year, surface), (1, 0))
      // reduceByKey => ((playerId, year, surface), (matches, wins)), same partitioner as rddServe

      val rddSeasonCached = rddServe.
        join(rddResults, num_partitions).
        map({case ((p, y, s), ((sp, fi, sw, a, d), (m, w))) => (p, y, s, m, w, sp, fi, sw, a, d)}).
        cache()
      // join => ((playerId, year, surface), ((servePoints, firstIn, serveWon, aces, doubleFaults), (matches, wins)))
      //         -> co-partitioned: no shuffle
      // map => (playerId, year, surface, matches, wins, servePoints, firstIn, serveWon, aces, doubleFaults)
      //        -> cached, used by both outputs

      // Output 1
      rddSeasonCached.
        map({case (p, y, _, m, w, sp, fi, sw, a, d) => ((p, y), (m, w, sp, fi, sw, a, d))}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2, v1._3+v2._3, v1._4+v2._4, v1._5+v2._5, v1._6+v2._6, v1._7+v2._7), num_partitions).
        map({case ((p, y), c) => (p, bRddPlayers.value.get(p), y, c)}).
        filter(x => x._2.isDefined).
        map({case (p, info, y, (m, w, sp, fi, sw, a, d)) =>
          ((m, p, y), (p, info.get._1, info.get._2, info.get._3, y, m, w, pct(w, m), sp, pct(fi, sp), pct(sw, sp), pct(a, sp), pct(d, sp)))}).
        coalesce(1).
        sortByKey(false).
        map(x => x._2).
        toDF("player_id", "name", "hand", "tour", "year", "matches", "wins", "win_pct",
          "serve_points", "first_in_pct", "serve_won_pct", "ace_pct", "df_pct").
        write.format("csv").option("header", "true").mode(SaveMode.Overwrite).
        save(Commons.getDatasetPath(writeMode, path_output_season))
      // map => ((playerId, year), (matches, wins, servePoints, firstIn, serveWon, aces, doubleFaults)) of one surface
      // reduceByKey => ((playerId, year), the same counts on all the surfaces)
      // map => (playerId, Option((name, hand, tour)), year, counts) -> broadcast lookup instead of the join
      // filter => known players (as the join of job 1)
      // map => ((matches, playerId, year), (playerId, name, hand, tour, year, matches, wins, win_pct, servePoints, first_in_pct, serve_won_pct, ace_pct, df_pct))
      // coalesce => 1 partition; sortByKey(false) => sorted by matches descending (ties by playerId, year)
      // map => (playerId, name, hand, tour, year, matches, wins, win_pct, servePoints, first_in_pct, serve_won_pct, ace_pct, df_pct)

      // Output 2 (from the cached season RDD)
      val rddCareer = rddSeasonCached.
        filter(x => SURFACES.contains(x._3)).
        map(x => ((x._1, x._3), (x._5, x._4))).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2), num_partitions)
      // filter => only Hard, Clay, Grass
      // map => ((playerId, surface), (wins, matches)) of one season
      // reduceByKey => ((playerId, surface), (careerWins, careerMatches)) on that surface

      val rddCareerTotal = rddCareer.
        map({case ((p, _), c) => (p, c)}).
        reduceByKey((v1,v2) => (v1._1+v2._1, v1._2+v2._2), num_partitions)
      // map => (playerId, (careerWins, careerMatches)) on one surface
      // reduceByKey => (playerId, (W, N)) on the three surfaces

      rddCareer.
        map({case ((p, s), (w, n)) => (p, (s, w, n))}).
        join(rddCareerTotal, num_partitions).
        mapValues({case ((s, w, n), (tw, tn)) => (s, w, n, tw, tn)}).
        mapValues({case (s, w, n, tw, tn) => (s, w, n, tw, tn, gapAndZ(w, n, tw, tn))}).
        mapValues({case (s, _, n, tw, tn, (gap, z)) =>
          (if (n >= MIN_MATCHES && tn - n >= MIN_MATCHES && gap >= MIN_GAP && z >= MIN_Z) (z, s) else (0.0, ""),
            if (n >= MIN_MATCHES) 1 else 0, tw, tn)}).
        reduceByKey((v1,v2) => (if (v1._1._1 > v2._1._1 || (v1._1._1 == v2._1._1 && v1._1._2 >= v2._1._2)) v1._1 else v2._1,
          v1._2+v2._2, v1._3, v1._4), num_partitions).
        mapValues({case ((_, s), enough, tw, tn) =>
          (tn, tw, if (s != "") s.toLowerCase + " specialist" else if (enough >= 2) "all-rounder" else "insufficient sample")}).
        map({case (p, (n, w, profile)) => (p, bRddPlayers.value.get(p), (n, w, profile))}).
        filter(x => x._2.isDefined).
        map({case (p, info, (n, w, profile)) => ((n, p), (p, info.get._1, info.get._2, info.get._3, n, w, pct(w, n), profile))}).
        coalesce(1).
        sortByKey(false).
        map(x => x._2).
        toDF("player_id", "name", "hand", "tour", "matches", "wins", "win_pct", "profile").
        write.format("csv").option("header", "true").mode(SaveMode.Overwrite).
        save(Commons.getDatasetPath(writeMode, path_output_profile))
      // map => (playerId, (surface, w, n))
      // join => (playerId, ((surface, w, n), (W, N))) -> rddCareerTotal is already partitioned with num_partitions
      // mapValues => (playerId, (surface, w, n, W, N)) -> mapValues (not map) keeps the partitioner of the join
      // mapValues => (playerId, (surface, w, n, W, N, (gap, z)))
      // mapValues => (playerId, ((z, surface), enough, W, N))
      // reduceByKey => (playerId, (max (z, surface), number of surfaces with enough matches, W, N))
      //                -> same partitioner as the join: no shuffle
      // mapValues => (playerId, (N, W, profile))
      // map => (playerId, Option((name, hand, tour)), (N, W, profile)) -> broadcast lookup instead of the join
      // filter => known players (as the join of job 1)
      // map => ((matches, playerId), (playerId, name, hand, tour, matches, wins, win_pct, profile))
      // coalesce => 1 partition; sortByKey(false) => sorted by matches descending (ties by playerId)
      // map => (playerId, name, hand, tour, matches, wins, win_pct, profile)

      // Both outputs are written: release the cached season RDD
      rddSeasonCached.unpersist()
    }
    else {
      println("Wrong job number")
    }

  }

}
