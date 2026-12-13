package tennis

/** Parsers for the project's CSV files (same style as lab104.MovieLensParser).
 *
 *  The files contain no quoted fields, so lines are split with a plain `split(",", -1)`:
 *  the quote-aware regex used in the labs (`,(?=(?:[^"]*"[^"]*")*[^"]*$)`) rescans the rest of
 *  the line at every comma, which is far too slow on the 52M lines of points.csv.
 *  Header lines are dropped because a numeric (or validated) field fails to parse.
 */
object TennisParser {

  val separator = ","
  val hands = Set("R", "L", "U")

  /** Function to parse point records (points.csv)
   *
   *  Columns: match_id, set_no, game_no, point_no, server_id, receiver_id, serve_number, is_ace,
   *  is_double_fault, server_won, game_score, serve_speed_kmh, serve_direction, rally_count,
   *  point_end, last_shot, net_point, point_duration_s, timestamp
   *
   *  @param line line that has to be parsed
   *  @return tuple containing matchId, serverId, receiverId, serveNumber, isAce, isDoubleFault,
   *          serverWon; none in case of input errors
   */
  def parsePointLine(line: String): Option[(String, String, String, Int, Int, Int, Int)] = {
    try {
      val input = line.split(separator, -1)
      Some(input(0), input(4), input(5), input(6).toInt, input(7).toInt, input(8).toInt, input(9).toInt)
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse match records (matches.csv)
   *
   *  Columns: match_id, tour, tourney_id, tourney_name, tourney_date, year, tourney_level, surface,
   *  round, best_of, winner_id, loser_id, score, then the real serve stats (w_*, l_*)
   *
   *  @param line line that has to be parsed
   *  @return tuple containing matchId, tour, tourneyLevel, year, surface, winnerId, loserId;
   *          none in case of input errors
   */
  def parseMatchLine(line: String): Option[(String, String, String, Int, String, String, String)] = {
    try {
      val input = line.split(separator, -1)
      Some(input(0), input(1), input(6), input(5).toInt, input(7), input(10), input(11))
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse player records (players.csv)
   *
   *  Columns: player_id, tour, name, hand, ioc
   *
   *  @param line line that has to be parsed
   *  @return tuple containing playerId, tour, name, hand, ioc; none in case of input errors
   *          (including the header, whose hand column is not R/L/U)
   */
  def parsePlayerLine(line: String): Option[(String, String, String, String, String)] = {
    try {
      val input = line.split(separator, -1)
      if (!hands.contains(input(3))) None
      else Some(input(0), input(1), input(2), input(3), input(4))
    } catch {
      case _: Exception => None
    }
  }

}
