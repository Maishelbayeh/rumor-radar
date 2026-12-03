package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Streaming Q1: Kafka `posts` -> parse JSON -> normalize Arabic text -> MinHash LSH match to a known claim
  * -> posts with no match get rumor_prob from the LR model (RumorModel) -> status per post:
  *      known_rumor  (LSH similarity >= minSim)   likely_rumor  (no match, rumor_prob >= likelyRumor)   unknown
  * -> console or MongoDB `posts`, and known_rumor posts -> Kafka `matched` (for Q2).
  * Needs the index first:  sbt "runMain rumorradar.BuildClaimIndex"
  * Later steps add: Bloom filter (reposts), LR rumor probability.
  *
  * Run (from spark/):
  *   sbt "runMain rumorradar.Q1Ingest sink=console"
  *   sbt "runMain rumorradar.Q1Ingest sink=mongo"
  * Options (key=value): sink=console|mongo  trigger=2 (seconds)  startingOffsets=latest|earliest  seconds=0 (0 = run forever)
  *                      minSim=0.5  likelyRumor=0.7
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
    val likelyAt   = opt.getOrElse("likelyRumor", "0.7").toDouble   // rumor_prob needed to call a post likely_rumor
    val rumorScore = RumorModel.load().map(m => RumorModel.scorer(spark, m))   // trained offline by TrainRumorModel

    // 1) SOURCE: an unbounded stream of records from Kafka (not a file: new rows keep arriving), parsed + normalized
    val posts = Common.kafkaPosts(spark, opt)

    // 2) MATCH + SINK inside foreachBatch: each micro-batch is a normal DataFrame, so we can cache it,
    //    count it, and write it with the batch MongoDB writer (errors show up immediately).
    val checkpoint = s"checkpoints/q1-$sink"        // Kafka offsets are saved here -> restart continues where it stopped
    posts.writeStream.foreachBatch { (batch: DataFrame, batchId: Long) =>
      val t0 = System.currentTimeMillis()
      batch.persist()                               // read this micro-batch from Kafka only once
      val lsh = ClaimMatcher.matchPosts(batch, index, minSim)
      // rumor_prob only for posts with NO known claim (matched posts keep null). The model runs on every row and the
      // value is then hidden for matched ones (cheap: ~0.1 ms per post; keeps the plan one straight line).
      val scored = rumorScore match {
        case Some(score) => score(lsh)
        case None        => lsh.withColumn("rumor_prob", lit(null).cast("double"))
      }
      val matched = scored
        .withColumn("rumor_prob", when(!col("matched"), col("rumor_prob")))
        .withColumn("status",
          when(col("matched"), "known_rumor")                       // LSH similarity >= minSim with a debunked claim
            .when(col("rumor_prob") >= likelyAt, "likely_rumor")     // new claim, but looks like a rumor -> human review
            .otherwise("unknown"))
        .persist()
      val counts = matched.agg(count(lit(1)), sum(col("matched").cast("int")),
        sum((col("status") === "likely_rumor").cast("int"))).head()   // forces the matching + scoring now
      def long(i: Int) = Option(counts.get(i)).map(_.toString.toLong).getOrElse(0L)
      val (n, withMatch, likely) = (counts.getLong(0), long(1), long(2))
      val nowMs = System.currentTimeMillis()
      val out = matched
        .withColumn("processed_at", (lit(nowMs) / 1000).cast("timestamp"))
        .withColumn("latency_ms", lit(nowMs) - col("sent_at_ms"))   // replayer sent it -> Spark matched it

      sink match {
        case "console" =>
          out.select(col("author_id"), col("type"), col("latency_ms"), col("status"), col("match.claim_id").as("claim_id"),
              col("match.similarity").as("sim"), col("rumor_prob"), substring(col("text_norm"), 1, 40).as("text_norm"))
            .orderBy(desc_nulls_last("sim"), desc_nulls_last("rumor_prob")).show(5, truncate = false)
        case "mongo" =>
          out.write.format("mongodb").mode("append")
            .option("spark.mongodb.connection.uri", mongoUri)
            .option("spark.mongodb.database", "rumor_radar")
            .option("spark.mongodb.collection", "posts")
            .save()                                 // _id = post_id -> upsert: re-running a batch never duplicates
        case other => sys.error(s"unknown sink: $other")
      }
      // 3) only known_rumor posts (they have a claim_id) -> Kafka `matched` (key = claim_id), read by Q2.
      //    likely_rumor posts have no claim yet, so Q2 cannot count them per claim.
      //    Q2 then never re-runs the LSH matching. If this batch is retried after a crash, the same messages
      //    may be sent twice: HLL distinct accounts stay the same, count(*) can be slightly higher.
      if (withMatch > 0) {
        out.where(col("matched"))
          .select(col("match.claim_id").as("key"),
            to_json(struct(col("post_id"), col("match.claim_id").as("claim_id"), col("author_id"), col("event_time"),
              col("match.similarity").as("similarity"), col("sent_at_ms"))).as("value"))
          .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", "matched").save()
      }
      println(f">>> [q1] batch $batchId%4d | $n%5d posts | $withMatch%4d known_rumor (sim >= $minSim) | $likely%4d likely_rumor (p >= $likelyAt) | " +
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
