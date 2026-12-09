package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Spread features for the rumor model, from the ArCOV19-Rumors propagation networks.
  *
  * Files (data/download_data.sh): data/raw/arcov19_rumors/{retweets,replies}/claimNNN.txt, made of blocks:
  *   ##<source tweet id>##
  *   <id of a retweet / of a tweet in its reply thread>
  *   ...
  * A Twitter id ("snowflake") contains its creation time:  time_ms = (id >> 22) + 1288834974657.
  * So we can count how much a tweet spread in its FIRST `hours` hours, not only in total.
  * Why only early spread: the model should flag a rumor while it is still spreading, not days later
  * when the total is known. (The reply thread can also contain OLDER tweets — the conversation it answers —
  * so we count only ids created after the source tweet.)
  *
  * Output per source tweet: tweet_id, sp_rt (retweets in the first hours), sp_rep (replies in the first hours),
  * both as log(1 + count) because a few tweets have thousands of retweets and most have 0.
  * There are NO account features: the dataset has no author ids, and a snowflake id does not contain the account.
  */
object SpreadFeatures {
  val TwitterEpochMs = 1288834974657L
  def timeMs(id: Long): Long = (id >> 22) + TwitterEpochMs

  val Cols: Seq[String] = Seq("sp_rt", "sp_rep")

  /** One file -> (source tweet id, count of ids created within `hours` after the source). */
  private def parse(content: String, hours: Double): Seq[(String, Long)] = {
    val windowMs = (hours * 3600 * 1000).toLong
    val out = scala.collection.mutable.ArrayBuffer[(String, Long)]()
    var src: Option[Long] = None
    var n = 0L
    def flush(): Unit = src.foreach(s => out += (s.toString -> n))
    content.split("\r?\n").map(_.trim).filter(_.nonEmpty).foreach { line =>
      if (line.startsWith("##")) { flush(); src = scala.util.Try(line.stripPrefix("##").stripSuffix("##").toLong).toOption; n = 0 }
      else src.foreach { s =>
        scala.util.Try(line.toLong).toOption.foreach { id =>
          val dt = timeMs(id) - timeMs(s)
          if (id != s && dt > 0 && dt <= windowMs) n += 1
        }
      }
    }
    flush()
    out.toSeq
  }

  /** tweet_id, sp_rt, sp_rep for every tweet that has a propagation block (others: join and fill 0). */
  def load(spark: SparkSession, hours: Double, dir: String = "data/raw/arcov19_rumors"): DataFrame = {
    import spark.implicits._
    def kind(name: String, colName: String): DataFrame =
      spark.sparkContext.wholeTextFiles(s"$dir/$name/*.txt")
        .flatMap { case (_, content) => parse(content, hours) }
        .toDF("tweet_id", "n")
        .groupBy("tweet_id").agg(max("n").as("n"))          // a tweet listed twice (two claims) -> same count
        .select(col("tweet_id"), log1p(col("n")).as(colName))
    kind("retweets", "sp_rt").join(kind("replies", "sp_rep"), Seq("tweet_id"), "full_outer").na.fill(0.0, Cols)
  }

  /** Adds sp_rt and sp_rep to tweets (column tweet_id); tweets with no block get 0. */
  def add(tweets: DataFrame, spread: DataFrame): DataFrame =
    tweets.join(spread, Seq("tweet_id"), "left").na.fill(0.0, Cols)
}
