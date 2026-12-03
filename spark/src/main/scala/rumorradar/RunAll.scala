package rumorradar

/** Runs Q1 (posts -> MongoDB posts) and Q2 (claim windows + alerts) together in ONE Spark application,
  * sharing one claim index. Each query has its own checkpoint and reads Kafka `posts` independently.
  *
  * Run (from spark/):  sbt "runMain rumorradar.RunAll"
  * Options: same as Q1/Q2, e.g. alertAccounts=50 seconds=0. Q1 always writes to MongoDB here.
  */
object RunAll {
  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args) + ("sink" -> "mongo")
    val spark = Common.session("RumorRadar", opt)
    val index = ClaimMatcher.loadIndex(spark)
    val q1 = Q1Ingest.start(spark, opt, index)
    val q2 = Q2Windows.start(spark, opt, index)
    val seconds = opt.getOrElse("seconds", "0").toLong
    if (seconds > 0) { spark.streams.awaitAnyTermination(seconds * 1000); q1.stop(); q2.stop() }
    else spark.streams.awaitAnyTermination()
    spark.stop()
  }
}
