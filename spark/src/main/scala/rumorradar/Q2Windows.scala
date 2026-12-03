package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

import com.mongodb.client.MongoClients
import org.bson.Document

import scala.collection.mutable

/** Streaming Q2 (stateful): how fast is each known claim spreading right now?
  *
  * Kafka `posts` -> match to a claim (same LSH matcher as Q1) -> keep matched posts ->
  *   per claim, window 10 min sliding every 1 min, on EVENT time, watermark 5 min:
  *     posts    = count(*)
  *     accounts = approx_count_distinct(author_id, rsd = 0.02)     (HyperLogLog++)
  *   output mode UPDATE -> foreachBatch -> MongoDB `claim_windows` (upsert, _id = claim_id|window_start)
  *   alert when accounts >= threshold -> Kafka topic `alerts` + MongoDB `alerts`
  *   The threshold can be changed WHILE RUNNING: every batch reads MongoDB settings {_id: "alerts", alert_accounts: N}
  *   (the dashboard slider writes it); if missing, the command-line value alertAccounts is used.
  *
  * Why these settings:
  *   - 10-min window / 1-min slide: a rumor burst lasts minutes; a new value every minute is fresh enough for an editor.
  *   - watermark 5 min: replayed posts arrive up to ~4 min late (replayer --late-frac); later than 5 min = dropped,
  *     so Spark can delete old windows from its state (bounded memory).
  *   - update mode: the dashboard needs the CURRENT count of an open window, not only when it closes (append).
  *   - foreachBatch: the Mongo connector has no streaming upsert of aggregates; in foreachBatch we upsert by _id.
  *
  * Run (from spark/):  sbt "runMain rumorradar.Q2Windows"
  * Options: alertAccounts=50  trigger=5  minSim=0.5  startingOffsets=latest  seconds=0
  */
object Q2Windows {

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-Q2", opt)
    val query = start(spark, opt, ClaimMatcher.loadIndex(spark))
    val seconds = opt.getOrElse("seconds", "0").toLong
    if (seconds > 0) { query.awaitTermination(seconds * 1000); query.stop() }
    else query.awaitTermination()
    spark.stop()
  }

  def start(spark: SparkSession, opt: Map[String, String], index: ClaimMatcher.Index): StreamingQuery = {
    val defaultAlert  = opt.getOrElse("alertAccounts", "50").toLong
    val triggerSec    = opt.getOrElse("trigger", "5").toInt
    val minSim        = opt.getOrElse("minSim", "0.5").toDouble
    val mongoUri      = Common.mongoUri(opt)
    val bootstrap     = opt.getOrElse("bootstrap", "localhost:9092")

    // 1) matched posts only: (claim_id, author_id, event_time)
    val matched = ClaimMatcher.matchPosts(Common.kafkaPosts(spark, opt), index, minSim)
      .where(col("matched"))
      .select(col("match.claim_id").as("claim_id"), col("author_id"), col("event_time"))

    // 2) STATEFUL windowed aggregation on event time
    val windows = matched
      .withWatermark("event_time", "5 minutes")
      .groupBy(window(col("event_time"), "10 minutes", "1 minute"), col("claim_id"))
      .agg(
        count(lit(1)).as("posts"),
        approx_count_distinct(col("author_id"), 0.02).as("accounts"))   // HLL++, 2% relative standard deviation

    // 3) SINK: upsert changed windows into MongoDB, emit alerts
    val alerted = mutable.Map[String, Long]()       // claim_id -> window start (ms) of its last alert (driver memory)
    windows.writeStream
      .outputMode("update")
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val t0 = System.currentTimeMillis()
        val alertAccounts = readThreshold(mongoUri, defaultAlert)   // may have been changed from the dashboard
        val out = batch.select(
            concat_ws("|", col("claim_id"), date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm")).as("_id"),
            col("claim_id"),
            col("window.start").as("window_start"),
            col("window.end").as("window_end"),
            col("posts"),
            col("accounts"),
            (col("accounts") >= alertAccounts).as("alert"),
            current_timestamp().as("updated_at"))
          .persist()
        val n = out.count()                         // runs Kafka read + match + window aggregation + state update
        val t1 = System.currentTimeMillis()
        if (n > 0) {
          out.write.format("mongodb").mode("append")
            .option("spark.mongodb.connection.uri", mongoUri)
            .option("spark.mongodb.database", "rumor_radar")
            .option("spark.mongodb.collection", "claim_windows")
            .save()                                 // same _id -> replaced, so each window is one document
          val t2 = System.currentTimeMillis()
          writeAlerts(spark, out, alerted, mongoUri, bootstrap)
          val t3 = System.currentTimeMillis()
          println(f">>> [q2] batch $batchId%4d | $n%4d windows updated -> claim_windows | alert threshold $alertAccounts accounts | " +
            f"aggregate ${t1 - t0}%5d ms, mongo ${t2 - t1}%4d ms, alerts ${t3 - t2}%4d ms | top:")
          out.orderBy(desc("accounts"), desc("window_start"))
            .select("claim_id", "window_start", "window_end", "posts", "accounts", "alert").show(5, truncate = false)
        }
        out.unpersist()
        ()
      }
      .option("checkpointLocation", "checkpoints/q2")   // offsets AND the window state are saved here
      .trigger(Trigger.ProcessingTime(s"$triggerSec seconds"))
      .queryName("q2")
      .start()
  }

  /** Current alert threshold from MongoDB `settings` (small driver-side read, once per batch). */
  private def readThreshold(mongoUri: String, default: Long): Long = {
    val client = MongoClients.create(mongoUri)
    try {
      val doc = client.getDatabase("rumor_radar").getCollection("settings").find(new Document("_id", "alerts")).first()
      if (doc == null || doc.get("alert_accounts") == null) default
      else doc.get("alert_accounts").asInstanceOf[Number].longValue()
    } finally client.close()
  }

  /** One alert per claim per burst: a sliding window means the same burst is inside 10 windows, so a claim
    * alerts again only if its new alert window starts >= 10 minutes after the last one. */
  private def writeAlerts(spark: SparkSession, out: DataFrame, alerted: mutable.Map[String, Long],
                          mongoUri: String, bootstrap: String): Unit = {
    val candidates = out.where(col("alert"))
      .groupBy("claim_id").agg(max_by(struct("window_start", "window_end", "posts", "accounts"), col("accounts")).as("w"))
      .select(col("claim_id"), col("w.*"))
      .collect()
    val fresh = candidates.filter { r =>
      val start = r.getAs[java.sql.Timestamp]("window_start").getTime
      alerted.get(r.getAs[String]("claim_id")).forall(last => start - last >= 10 * 60 * 1000)
    }
    if (fresh.isEmpty) return
    fresh.foreach(r => alerted(r.getAs[String]("claim_id")) = r.getAs[java.sql.Timestamp]("window_start").getTime)

    import spark.implicits._
    val alerts = fresh.map(r => (r.getAs[String]("claim_id"), r.getAs[java.sql.Timestamp]("window_start"),
        r.getAs[java.sql.Timestamp]("window_end"), r.getAs[Long]("posts"), r.getAs[Long]("accounts")))
      .toSeq.toDF("claim_id", "window_start", "window_end", "posts", "accounts")
      .withColumn("alerted_at", current_timestamp())
    // Kafka `alerts`: key = claim_id, value = JSON (other services could subscribe)
    alerts.select(col("claim_id").as("key"), to_json(struct(col("*"))).as("value"))
      .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", "alerts").save()
    // MongoDB `alerts`: what the dashboard lists
    alerts.withColumn("_id", concat_ws("|", col("claim_id"), date_format(col("window_start"), "yyyy-MM-dd'T'HH:mm")))
      .write.format("mongodb").mode("append")
      .option("spark.mongodb.connection.uri", mongoUri)
      .option("spark.mongodb.database", "rumor_radar")
      .option("spark.mongodb.collection", "alerts")
      .save()
    fresh.foreach(r => println(s"!!! ALERT claim ${r.getAs[String]("claim_id")}: ${r.getAs[Long]("accounts")} distinct accounts " +
      s"in window starting ${r.getAs[java.sql.Timestamp]("window_start").toInstant} (UTC)"))
  }
}
