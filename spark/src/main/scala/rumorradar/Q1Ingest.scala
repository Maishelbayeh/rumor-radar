package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Streaming Q1: Kafka `posts` -> parse JSON -> normalize Arabic text -> MinHash LSH match to a known claim
  * -> console or MongoDB `posts`, and matched posts -> Kafka `matched` (for Q2).
  * Needs the index first:  sbt "runMain rumorradar.BuildClaimIndex"
  * Later steps add: Bloom filter (reposts), LR rumor probability.
  *
  * Run (from spark/):
  *   sbt "runMain rumorradar.Q1Ingest sink=console"
  *   sbt "runMain rumorradar.Q1Ingest sink=mongo"
  * Options (key=value): sink=console|mongo  trigger=2 (seconds)  startingOffsets=latest|earliest  seconds=0 (0 = run forever)  minSim=0.5
  */
object Q1Ingest {

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-Q1", opt)
    val query = start(spark, opt, ClaimMatcher.loadIndex(spark))
    val seconds = opt.getOrElse("seconds", "0").toLong
    if (seconds > 0) { query.awaitTermination(seconds * 1000); query.stop() }
    else query.awaitTermination()
    spark.stop()
  }

  def start(spark: SparkSession, opt: Map[String, String], index: ClaimMatcher.Index): StreamingQuery = {
    val sink       = opt.getOrElse("sink", "console")
    val triggerSec = opt.getOrElse("trigger", "2").toInt
    val minSim     = opt.getOrElse("minSim", "0.5").toDouble   // Jaccard needed to call it a match
    val mongoUri   = Common.mongoUri(opt)
    val bootstrap  = Common.bootstrap(opt)

    // 1) SOURCE: an unbounded stream of records from Kafka (not a file: new rows keep arriving), parsed + normalized
    val posts = Common.kafkaPosts(spark, opt)

    // 2) MATCH + SINK inside foreachBatch: each micro-batch is a normal DataFrame, so we can cache it,
    //    count it, and write it with the batch MongoDB writer (errors show up immediately).
    val checkpoint = s"checkpoints/q1-$sink"        // Kafka offsets are saved here -> restart continues where it stopped
    posts.writeStream.foreachBatch { (batch: DataFrame, batchId: Long) =>
      val t0 = System.currentTimeMillis()
      batch.persist()                               // read this micro-batch from Kafka only once
      val matched = ClaimMatcher.matchPosts(batch, index, minSim).persist()
      val counts = matched.agg(count(lit(1)), sum(col("matched").cast("int"))).head()   // forces the matching now
      val (n, withMatch) = (counts.getLong(0), Option(counts.get(1)).map(_.toString.toLong).getOrElse(0L))
      val nowMs = System.currentTimeMillis()
      val out = matched
        .withColumn("processed_at", (lit(nowMs) / 1000).cast("timestamp"))
        .withColumn("latency_ms", lit(nowMs) - col("sent_at_ms"))   // replayer sent it -> Spark matched it

      sink match {
        case "console" =>
          out.select(col("author_id"), col("type"), col("latency_ms"), col("match.claim_id").as("claim_id"),
              col("match.similarity").as("sim"), col("matched"), substring(col("text_norm"), 1, 45).as("text_norm"))
            .orderBy(desc_nulls_last("sim")).show(5, truncate = false)
        case "mongo" =>
          out.write.format("mongodb").mode("append")
            .option("spark.mongodb.connection.uri", mongoUri)
            .option("spark.mongodb.database", "rumor_radar")
            .option("spark.mongodb.collection", "posts")
            .save()                                 // _id = post_id -> upsert: re-running a batch never duplicates
        case other => sys.error(s"unknown sink: $other")
      }
      // 3) posts that matched a known claim -> Kafka `matched` (key = claim_id), read by Q2.
      //    Q2 then never re-runs the LSH matching. If this batch is retried after a crash, the same messages
      //    may be sent twice: HLL distinct accounts stay the same, count(*) can be slightly higher.
      if (withMatch > 0) {
        out.where(col("matched"))
          .select(col("match.claim_id").as("key"),
            to_json(struct(col("post_id"), col("match.claim_id").as("claim_id"), col("author_id"), col("event_time"),
              col("match.similarity").as("similarity"), col("sent_at_ms"))).as("value"))
          .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", "matched").save()
      }
      println(f">>> [q1] batch $batchId%4d | $n%5d posts | $withMatch%4d matched a known claim (sim >= $minSim) | " +
        f"match+write ${System.currentTimeMillis() - t0}%5d ms -> $sink")
      matched.unpersist(); batch.unpersist()
      ()
    }
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(s"$triggerSec seconds"))
      .queryName("q1")
      .start()
  }
}
