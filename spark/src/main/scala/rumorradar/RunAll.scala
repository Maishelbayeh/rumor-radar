package rumorradar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

/** The live system: Q1 (Kafka posts -> decide -> MongoDB posts + Kafka matched) and Q2 (Kafka matched -> claim
  * windows + alerts) together in ONE Spark application.
  *
  * Every start opens a NEW RUN: new MongoDB collections and a new checkpoint folder (see Runs).
  * While it runs, a small control loop looks every 0.5 s for a request from the dashboard:
  *   new_run   stop Q1 + Q2, open the next run, start them again. Spark, the claim index and the model stay in
  *             memory, so this takes a few seconds instead of a full restart.
  *   analyse   run the Spark SQL insights (BatchAnalytics) on the current run, NEXT TO the stream, in its own
  *             FAIR scheduler pool so the streaming batches keep getting CPU cores.
  *
  * Run:  bash spark/submit.sh rumorradar.RunAll                    new run
  *       bash spark/submit.sh rumorradar.RunAll resume=true        continue the last run from its checkpoint
  * Options: same as Q1/Q2, e.g. alertAccounts=50 seconds=0. Q1 always writes to MongoDB here.
  */
object RunAll {
  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args) ++ Map("sink" -> "mongo", "spark.scheduler.mode" -> "FAIR")
    val uri = Common.mongoUri(opt)
    val spark = Common.session("RumorRadar", opt)
    val index = ClaimMatcher.loadIndex(spark)

    // Q2 first: it must already be listening on `matched` when Q1 sends the first match
    def startQueries(run: String): Seq[StreamingQuery] = {
      val o = opt + ("run" -> run)
      Seq(Q2Windows.start(spark, o), Q1Ingest.start(spark, o, index))
    }

    Runs.requested(uri, "new_run")                              // forget a request from before this start
    var run = if (opt.get("resume").contains("true")) Runs.latest(uri).getOrElse(Runs.create(uri)) else Runs.create(uri)
    var queries = startQueries(run)
    val seconds = opt.getOrElse("seconds", "0").toLong
    val stopAt = if (seconds > 0) System.currentTimeMillis() + seconds * 1000 else Long.MaxValue

    while (System.currentTimeMillis() < stopAt && queries.forall(_.isActive)) {
      Runs.heartbeat(uri, run)
      if (Runs.requested(uri, "new_run")) {
        queries.foreach(_.stop())
        Runs.end(uri, run)
        run = Runs.create(uri)
        queries = startQueries(run)
      }
      if (Runs.requested(uri, "analyse")) analyse(spark, opt + ("run" -> run), uri, run)
      Thread.sleep(500)
    }
    queries.flatMap(_.exception).foreach(e => println(s"!!! a streaming query failed: ${e.getMessage}"))
    queries.foreach(_.stop())
    Runs.end(uri, run)
    spark.stop()
  }

  /** Spark SQL insights in a separate thread, so the control loop and the stream go on. */
  private def analyse(spark: SparkSession, opt: Map[String, String], uri: String, run: String): Unit = {
    Runs.set(uri, run, "analysis" -> "running")
    val t = new Thread(() => {
      spark.sparkContext.setLocalProperty("spark.scheduler.pool", "batch")   // Q1 and Q2 stay in the default pool
      val result = try { BatchAnalytics.run(spark, opt); "done" } catch { case e: Throwable =>
        println(s"!!! analysis failed: $e"); "failed" }
      Runs.set(uri, run, "analysis" -> result, "analysis_at" -> new java.util.Date())
    }, "analysis")
    t.setDaemon(true)
    t.start()
  }
}
