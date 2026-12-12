package tennis

/** Parsers for the project's CSV files (same style as lab104.MovieLensParser). */
object TennisParser {

  val commaRegex = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)"

  /** points: (matchId, serverId, receiverId, serveNumber, isAce, isDoubleFault, serverWon) */
  def parsePointLine(line: String): Option[(String, Long, Long, Int, Int, Int, Int)] = {
    try {
      val c = line.split(commaRegex, -1)
      Some((c(0).trim, c(1).trim.toLong, c(2).trim.toLong, c(3).trim.toInt,
        c(4).trim.toInt, c(5).trim.toInt, c(6).trim.toInt))
    } catch {
      case _: Exception => None
    }
  }

  // TODO: parseMatchLine, parsePlayerLine (once the final schemas are fixed)
}
