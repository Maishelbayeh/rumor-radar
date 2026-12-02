package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQueryListener, Trigger}
import org.apache.spark.sql.types._

/** Streaming Q1: Kafka `posts` -> parse JSON -> normalize Arabic text -> MinHash LSH match to a known claim
  * -> console or MongoDB `posts`. Needs the index first:  sbt "runMain rumorradar.BuildClaimIndex"
  * Later steps add: Bloom filter (reposts), LR rumor probability.
  *
  * Run (from spark/):
  *   sbt "runMain rumorradar.Q1Ingest sink=console"
  *   sbt "runMain rumorradar.Q1Ingest sink=mongo"
  * Options (key=value): sink=console|mongo  trigger=2 (seconds)  startingOffsets=latest|earliest  seconds=0 (0 = run forever)  minSim=0.5
  */
object Q1Ingest {

  // The JSON the replayer sends (see producer/replayer.py)
  val postSchema: StructType = new StructType()
    .add("post_id", StringType)
    .add("author_id", StringType)
    .add("text", StringType)
    .add("event_time", StringType)
    .add("type", StringType)              // post | share | burst
    .add("orig_post_id", StringType)
    .add("sent_at_ms", LongType)
    .add("truth", new StructType()        // ground truth: stored for evaluation, never used by the pipeline
      .add("dataset", StringType).add("claim", StringType).add("label", StringType))

  def main(args: Array[String]): Unit = {
    val opt = args.map(_.split("=", 2)).collect { case Array(k, v) => k -> v }.toMap
    val sink            = opt.getOrElse("sink", "console")
    val triggerSec      = opt.getOrElse("trigger", "2").toInt
    val startingOffsets = opt.getOrElse("startingOffsets", "latest")
    val seconds         = opt.getOrElse("seconds", "0").toLong
    val bootstrap       = opt.getOrElse("bootstrap", "localhost:9092")
    val mongoUri        = opt.getOrElse("mongo", "mongodb://localhost:27018")
    val minSim          = opt.getOrElse("minSim", "0.5").toDouble   // Jaccard needed to call it a match

    val spark = SparkSession.builder()
      .appName("RumorRadar-Q1")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "6")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(new ProgressPrinter)   // prints proof of streaming after every micro-batch

    // 1) SOURCE: an unbounded stream of records from Kafka (not a file: new rows keep arriving)
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrap)
      .option("subscribe", "posts")
      .option("startingOffsets", startingOffsets)   // latest = only posts sent after the query starts
      .option("failOnDataLoss", "false")
      .load()                                       // columns: key, value, topic, partition, offset, timestamp

    // 2) PARSE + NORMALIZE
    val posts = parseAndNormalize(raw)

    // 3) MATCH + SINK. Everything runs inside foreachBatch: each micro-batch is a normal DataFrame, so we can
    //    join it with the claim index and keep the best claim per post (groupBy) without needing a watermark.
    val index = ClaimMatcher.loadIndex(spark)
    val checkpoint = s"checkpoints/q1-$sink"        // Kafka offsets are saved here -> restart continues where it stopped
    val writer = posts.writeStream.foreachBatch { (batch: DataFrame, batchId: Long) =>
      val t0 = System.currentTimeMillis()
      batch.persist()                               // read this micro-batch from Kafka ONCE (matching uses it 3 times)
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
      println(f">>> batch $batchId%4d | $n%5d posts | $withMatch%4d matched a known claim (sim >= $minSim) | " +
        f"match+write ${System.currentTimeMillis() - t0}%5d ms -> $sink")
      matched.unpersist(); batch.unpersist()
      ()
    }
    val query = writer
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(s"$triggerSec seconds"))
      .queryName(s"q1-$sink")
      .start()

    if (seconds > 0) { query.awaitTermination(seconds * 1000); query.stop() }
    else query.awaitTermination()
    spark.stop()
  }

  def parseAndNormalize(raw: DataFrame): DataFrame =
    raw
      .select(
        from_json(col("value").cast("string"), postSchema).as("p"),
        col("partition").as("kafka_partition"),
        col("offset").as("kafka_offset"),
        col("timestamp").as("kafka_time"))
      .select("p.*", "kafka_partition", "kafka_offset", "kafka_time")
      .where(col("post_id").isNotNull && col("text").isNotNull)            // drop malformed JSON
      .withColumn("_id", col("post_id"))                                    // MongoDB key -> a replayed batch overwrites, no duplicates
      .withColumn("event_time", to_timestamp(col("event_time")))            // "2026-11-30T20:34:43.123Z" -> timestamp
      .withColumn("text_norm", ArabicText.normalize(col("text")))

}

/** After each micro-batch, print: batch number, rows read, rates, and the Kafka offsets reached per partition.
  * Growing batch ids + moving offsets + row counts that follow the replayer's rate = it is really a stream. */
class ProgressPrinter extends StreamingQueryListener {
  override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit =
    println(s">>> stream started: ${e.name}")
  override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit =
    println(s">>> stream stopped ${e.exception.map(x => s"with error: $x").getOrElse("")}")
  override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = {
    val p = e.progress
    if (p.numInputRows == 0) return
    val src = p.sources.head
    // endOffset looks like {"posts":{"0":1588,"1":2291,...}}
    val offsets = "\"(\\d)\":(\\d+)".r.findAllMatchIn(src.endOffset).map(m => s"p${m.group(1)}=${m.group(2)}").mkString(" ")
    println(f">>> batch ${p.batchId}%4d | rows ${p.numInputRows}%6d | in ${p.inputRowsPerSecond}%8.1f rows/s" +
      f" | processed ${p.processedRowsPerSecond}%8.1f rows/s | batch took ${p.batchDuration}%5d ms | offsets $offsets")
  }
}
