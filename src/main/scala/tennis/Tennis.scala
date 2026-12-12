package tennis

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import utils._

/** Exam project main application.
 *
 *  Usage: spark-submit --class tennis.Tennis TennisProject.jar <local|remote|sharedRemote> <job>
 *    job 1 = non-optimized version
 *    job 2 = optimized version
 */
object Tennis {

  val pathToDatasets = "/datasets/big/tennis/"
  val pathPoints = pathToDatasets + "points.csv"
  val pathMatches = pathToDatasets + "matches.csv"
  val pathPlayers = pathToDatasets + "players.csv"

  val pathOutput = "/output/tennis/"

  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf().setAppName("Tennis job")
    val spark = SparkSession.builder.config(sparkConf).getOrCreate()

    if (args.length < 2) {
      println("Arguments: <local|remote|sharedRemote> <job: 1 = non-optimized, 2 = optimized>")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode
    val job = args(1)

    val rddPoints = spark.sparkContext
      .textFile(Commons.getDatasetPath(deploymentMode, pathPoints))
      .flatMap(TennisParser.parsePointLine)

    job match {
      case "1" => println("TODO: non-optimized job")
      case "2" => println("TODO: optimized job")
      case _ => println("Wrong job number")
    }
  }
}
