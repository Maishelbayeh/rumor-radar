package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Streaming Q1 — decides, for every post, what it is.
  *
  * Every `trigger` seconds Spark takes the new messages of Kafka topic `posts` as one micro-batch and:
  *   1. parses the JSON and normalizes the Arabic text                     (Common.kafkaPosts)
  *   2. Bloom filter: same account + same text seen before?  -> status "duplicate", skip steps 3-4   (RepostFilter)
  *   3. MinHash LSH: closest known debunked claim + Jaccard similarity    (ClaimMatcher)
  *   4. no match -> logistic-regression rumor probability                 (RumorModel)
  *   5. status:  known_rumor   similarity >= min_similarity  (repeats a claim fact-checkers already debunked)
  *               verified_true same, but the fact-checkers confirmed the claim (label True)
  *               likely_rumor  no match, rumor_prob >= likely_rumor  (looks like a NEW rumor -> human review)
  *               unknown       anything else
  *               duplicate     step 2
  *   6. writes every post to MongoDB `posts` (MongoDB Spark Connector), and known_rumor posts to Kafka `matched`,
  *      which Q2 reads to count how fast each claim spreads.
  * min_similarity and likely_rumor are read from MongoDB `settings` at EVERY batch, so the dashboard sliders
  * change the decisions while the stream runs.
  *
  * Run:  bash spark/submit.sh rumorradar.Q1Ingest sink=mongo        (or RunAll for Q1 + Q2 together)
  * Options (key=value): sink=console|mongo  trigger=2  startingOffsets=latest|earliest  seconds=0 (0 = forever)
  *                      minSim=0.5  likelyRumor=0.7   (defaults when MongoDB has no settings)
  *                      bloom=on|off  bloomItems=1000000  bloomFpp=0.01
  *                      model=on|off  (off = no rumor model, every unmatched post is "unknown"; only to measure its cost)
  */
object Q1Ingest {

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-Q1", opt)
    val query = start(spark, opt, ClaimMatcher.loadIndex(spark))
    Common.runFor(spark, opt)
    query.stop()
    spark.stop()
  }

  def start(spark: SparkSession, opt: Map[String, String], index: ClaimMatcher.Index): StreamingQuery = {
    val sink          = opt.getOrElse("sink", "console")
    val triggerSec    = opt.getOrElse("trigger", "2").toInt
    val defaultMinSim = opt.getOrElse("minSim", "0.5").toDouble
    val defaultLikely = opt.getOrElse("likelyRumor", "0.7").toDouble
    val mongoUri      = Common.mongoUri(opt)
    val bootstrap     = Common.bootstrap(opt)
    val rumorScore    =                                              // trained offline by TrainRumorModel
      if (opt.getOrElse("model", "on") == "on") RumorModel.load().map(m => RumorModel.scorer(spark, m))
      else { println(">>> rumor model OFF (model=off)"); None }
    val checkpoint    = s"${Runs.checkpoints(opt)}/q1-$sink"     // Kafka offsets are saved here -> a restart continues where it stopped

    val reposts =
      if (opt.getOrElse("bloom", "on") == "on")
        Some(new RepostFilter(s"$checkpoint-bloom", opt.getOrElse("bloomItems", "1000000").toLong,
          opt.getOrElse("bloomFpp", "0.01").toDouble))
      else None
    reposts.foreach(f => println(s">>> repost Bloom filter: m = ${f.bitSize} bits (${f.bitSize / 8 / 1024} KB), k = ${f.numHashes}"))

    // SOURCE: an unbounded stream of Kafka records (new rows keep arriving), parsed + normalized
    val posts = Common.kafkaPosts(spark, opt)
      .withColumn("repost_key", xxhash64(col("author_id"), col("text_norm")))

    // Each micro-batch is a normal DataFrame inside foreachBatch: we can cache it, count it and write it
    // with the batch MongoDB writer (errors show up immediately).
    posts.writeStream.foreachBatch { (batch: DataFrame, batchId: Long) =>
      val t0 = System.currentTimeMillis()
      batch.persist()                               // read this micro-batch from Kafka only once
      val minSim = MongoSide.setting(mongoUri, "pipeline", "min_similarity", defaultMinSim)
      val likelyAt = MongoSide.setting(mongoUri, "pipeline", "likely_rumor", defaultLikely)

      // step 2: Bloom filter on the driver (one Long per post, in arrival order)
      val duplicateIds: Set[String] = reposts match {
        case Some(filter) =>
          val keys = batch.select("post_id", "repost_key", "kafka_partition", "kafka_offset")
            .orderBy("kafka_partition", "kafka_offset").collect()
          val seen = filter.check(batchId, keys.map(_.getLong(1)))
          keys.zip(seen).collect { case (r, true) => r.getString(0) }.toSet
        case None => Set.empty
      }
      val tBloom = System.currentTimeMillis()
      val isDuplicate = udf((id: String) => duplicateIds.contains(id))
      val fresh = batch.where(!isDuplicate(col("post_id")))

      // steps 3-5: LSH match -> rumor model for posts with no match -> status
      val lsh = ClaimMatcher.splitByVerdict(ClaimMatcher.matchPosts(fresh, index, minSim))
      val scored = rumorScore match {
        case Some(score) => score(lsh)
        case None        => lsh.withColumn("rumor_prob", lit(null).cast("double"))
      }
      val decided = scored
        .withColumn("rumor_prob", when(!col("matched") && !col("verified"), col("rumor_prob")))   // matched posts do not need it
        .withColumn("status",
          when(col("matched"), "known_rumor")
            .when(col("verified"), "verified_true")
            .when(col("rumor_prob") >= likelyAt, "likely_rumor")
            .otherwise("unknown"))
      val duplicates = batch.where(isDuplicate(col("post_id")))
        .withColumn("matched", lit(false)).withColumn("verified", lit(false)).withColumn("status", lit("duplicate"))
      val nowMs = System.currentTimeMillis()
      val out = decided.unionByName(duplicates, allowMissingColumns = true)   // duplicates: match / rumor_prob = null
        .drop("repost_key")
        .withColumn("processed_at", (lit(nowMs) / 1000).cast("timestamp"))
        .withColumn("latency_ms", lit(nowMs) - col("sent_at_ms"))           // replayer sent it -> Spark decided
        .persist()

      val c = out.agg(count(lit(1)), sum(col("matched").cast("int")),
        sum((col("status") === "likely_rumor").cast("int")),
        expr("percentile_approx(latency_ms, 0.5)"), max("latency_ms"), sum(col("verified").cast("int"))).head()   // forces matching + scoring now
      def num(i: Int): Long = Option(c.get(i)).map(_.toString.toLong).getOrElse(0L)
      val (n, known, likely, latP50, latMax) = (num(0), num(1), num(2), num(3), num(4))

      val tDecide = System.currentTimeMillis()

      // step 6: sinks
      sink match {
        case "console" =>
          out.select(col("author_id"), col("type"), col("latency_ms"), col("status"), col("match.claim_id").as("claim_id"),
              col("match.similarity").as("sim"), col("rumor_prob"), substring(col("text_norm"), 1, 40).as("text_norm"))
            .orderBy(desc_nulls_last("sim"), desc_nulls_last("rumor_prob")).show(5, truncate = false)
        case "mongo" =>
          out.write.format("mongodb").mode("append")
            .option("spark.mongodb.connection.uri", mongoUri)
            .option("spark.mongodb.database", MongoSide.Database)
            .option("spark.mongodb.collection", Runs.coll(opt, "posts"))
            .save()                                 // _id = post_id -> a re-run batch replaces, never duplicates
        case other => sys.error(s"unknown sink: $other")
      }
      val tStore = System.currentTimeMillis()
      // Only known_rumor posts have a claim_id, so only they go to Q2 (key = claim_id). If this batch is re-run
      // after a crash, a message may be sent twice: HLL distinct accounts stay the same, count(*) can be a bit higher.
      if (known > 0) {
        out.where(col("matched"))
          .select(col("match.claim_id").as("key"),
            to_json(struct(col("post_id"), col("match.claim_id").as("claim_id"), col("author_id"), col("event_time"),
              col("match.similarity").as("similarity"), col("sent_at_ms"))).as("value"))
          .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", "matched").save()
      }
      reposts.foreach(_.save(batchId))              // only after the batch was written
      val ms = System.currentTimeMillis() - t0
      if (sink == "mongo" && n > 0)
        MongoSide.writeMetrics(mongoUri, Runs.coll(opt, "q1_batches"), "q1", batchId, Map(
          "posts" -> n, "duplicates" -> duplicateIds.size.toLong, "known_rumor" -> known, "likely_rumor" -> likely, "verified_true" -> num(5),
          "duration_ms" -> ms, "trigger_ms" -> triggerSec * 1000L, "latency_p50_ms" -> latP50, "latency_max_ms" -> latMax,
          // where the time of this batch went: read + parse + Bloom | LSH + model | MongoDB write | Kafka `matched` + save
          "read_bloom_ms" -> (tBloom - t0), "decide_ms" -> (tDecide - tBloom), "store_ms" -> (tStore - tDecide),
          "publish_ms" -> (System.currentTimeMillis() - tStore),
          "min_similarity" -> minSim, "likely_threshold" -> likelyAt))
      println(f">>> [q1] batch $batchId%4d | $n%5d posts | ${duplicateIds.size}%4d duplicate | $known%4d known_rumor (sim >= $minSim) | " +
        f"$likely%4d likely_rumor (p >= $likelyAt) | latency p50 $latP50%6d ms | took $ms%5d ms -> $sink")
      out.unpersist(); batch.unpersist()
      ()
    }
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(s"$triggerSec seconds"))
      .queryName("q1")
      .start()
  }
}
