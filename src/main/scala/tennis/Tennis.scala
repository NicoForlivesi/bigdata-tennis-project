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

    if (job=="1"){
      // TODO: port the non-optimized version from the development notebook
      //       (outputs: path_output_season, path_output_profile)
      printInputCounts(rddPoints.count(), rddMatches.count(), rddPlayers.count())
    }
    else if (job=="2"){
      // TODO: port the optimized version from the development notebook
      //       (outputs: path_output_season, path_output_profile)
      printInputCounts(rddPoints.count(), rddMatches.count(), rddPlayers.count())
    }
    else {
      println("Wrong job number")
    }

  }

  /** Temporary sanity check until the jobs are ported */
  def printInputCounts(points: Long, matches: Long, players: Long): Unit = {
    println(s"Points: $points, matches: $matches, players: $players")
  }

}
