package rumorradar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.types._

/** Shared by Q1, Q2 and RunAll: command-line options, Spark session, Kafka source, progress printing. */
object Common {

  /** "key=value" arguments -> Map. Example: sink=mongo seconds=60 */
  def parseArgs(args: Array[String]): Map[String, String] =
    args.map(_.split("=", 2)).collect { case Array(k, v) => k -> v }.toMap

  def session(name: String, opt: Map[String, String] = Map.empty): SparkSession = {
    val builder = SparkSession.builder()
      .appName(name)
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      // Local mode: bind the driver to the loopback address. Otherwise Spark uses the machine's network address,
      // and after a network change (other Wi-Fi, VPN) it can fail to start ("BlockManagerId ... is null").
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", opt.getOrElse("partitions", "2"))  // Q2 state is small; each state partition = files per batch
      // Checkpoint + state files through the Hadoop FileSystem API instead of the default FileContext API.
      // Measured on Windows: walCommit ~430 ms -> ~20 ms, commitOffsets ~460 ms -> ~20 ms per batch.
      // Safe for a local disk (atomic rename); the FileContext default matters only for HDFS-like stores.
      .config("spark.sql.streaming.checkpointFileManagerClass",
        "org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager")
    opt.filter(_._1.startsWith("spark.")).foreach { case (k, v) => builder.config(k, v) }  // any spark.* option from the command line
    val spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(new ProgressPrinter)   // prints proof of streaming after every micro-batch
    spark
  }

  /** Keep the running streaming queries alive: `seconds` from the command line, or forever if 0 / missing. */
  def runFor(spark: SparkSession, opt: Map[String, String]): Unit = {
    val seconds = opt.getOrElse("seconds", "0").toLong
    if (seconds > 0) spark.streams.awaitAnyTermination(seconds * 1000) else spark.streams.awaitAnyTermination()
  }

  def mongoUri(opt: Map[String, String]): String = opt.getOrElse("mongo", "mongodb://localhost:27018")
  def bootstrap(opt: Map[String, String]): String = opt.getOrElse("bootstrap", "localhost:9092")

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

  /** Kafka topic `posts` as an unbounded streaming DataFrame, parsed and normalized. */
  def kafkaPosts(spark: SparkSession, opt: Map[String, String]): DataFrame = {
    // At most this many posts in one micro-batch. If Spark was slow or stopped, the waiting posts are then worked off in
    // several normal batches (the dashboard keeps moving) instead of one huge batch. 6,000 per 2 s = 3 x our highest rate.
    val limit = opt.getOrElse("maxPerTrigger", "6000")
    parseAndNormalize(kafkaTopic(spark, opt + ("maxOffsetsPerTrigger" -> limit), "posts"))
  }

  /** A Kafka topic as an unbounded streaming DataFrame: key, value, topic, partition, offset, timestamp. */
  def kafkaTopic(spark: SparkSession, opt: Map[String, String], topic: String): DataFrame =
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrap(opt))
      .option("subscribe", topic)
      .option("startingOffsets", opt.getOrElse("startingOffsets", "latest"))  // latest = only messages sent after start
      .option("failOnDataLoss", "false")
      .options(opt.filter(_._1 == "maxOffsetsPerTrigger"))
      // Kafka's default fetch.max.wait.ms = 500: a fetch sent ahead for data that is not there yet can hold the next
      // task up to 0.5 s. Measured at 300 posts/s on a read-only query: batch median 592 ms -> 427 ms with 10 ms.
      .option("kafka.fetch.max.wait.ms", "10")
      .options(opt.filter { case (k, _) => k.startsWith("kafka.") && k != "kafka.bootstrap.servers" })  // e.g. kafka.fetch.max.wait.ms=10
      .load()

  // The JSON Q1 writes to Kafka `matched` (one message per post that matched a known claim)
  val matchedSchema: StructType = new StructType()
    .add("post_id", StringType)
    .add("claim_id", StringType)
    .add("author_id", StringType)
    .add("event_time", StringType)
    .add("similarity", DoubleType)
    .add("sent_at_ms", LongType)

  /** Kafka topic `matched` (written by Q1) -> (post_id, claim_id, author_id, event_time, similarity, sent_at_ms). */
  def kafkaMatched(spark: SparkSession, opt: Map[String, String]): DataFrame =
    kafkaTopic(spark, opt, "matched")
      .select(from_json(col("value").cast("string"), matchedSchema).as("m"))
      .select("m.*")
      .where(col("claim_id").isNotNull && col("author_id").isNotNull)
      .withColumn("event_time", to_timestamp(col("event_time")))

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

/** After each micro-batch, print: query, batch number, rows read, rates, Kafka offsets reached per partition,
  * and for stateful queries (Q2) the state size, rows dropped as too late, and the current watermark.
  * Growing batch ids + moving offsets + row counts that follow the replayer's rate = it is really a stream. */
class ProgressPrinter extends StreamingQueryListener {
  override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit =
    println(s">>> stream started: ${e.name}")
  override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit =
    println(s">>> stream stopped ${e.exception.map(x => s"with error: $x").getOrElse("")}")
  override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = {
    val p = e.progress
    if (p.numInputRows == 0) return
    // endOffset looks like {"posts":{"0":1588,"1":2291,...}}
    val offsets = "\"(\\d)\":(\\d+)".r.findAllMatchIn(p.sources.head.endOffset)
      .map(m => s"p${m.group(1)}=${m.group(2)}").mkString(" ")
    val state = p.stateOperators.headOption.map { s =>
      s" | state rows ${s.numRowsTotal} | dropped late ${s.numRowsDroppedByWatermark} | watermark ${p.eventTime.get("watermark")}" +
      s" | state update ${s.allUpdatesTimeMs} ms, commit ${s.commitTimeMs} ms"
    }.getOrElse("")
    // where the batch time went: addBatch = our processing + sink, walCommit/commitOffsets = checkpoint writes
    val d = p.durationMs
    val parts = Seq("latestOffset", "addBatch", "walCommit", "commitOffsets").flatMap(k => Option(d.get(k)).map(v => s"$k=$v"))
    println(s">>> [${p.name}] timing ms: ${parts.mkString(" ")}")
    println(f">>> [${p.name}] batch ${p.batchId}%4d | rows ${p.numInputRows}%6d | in ${p.inputRowsPerSecond}%7.1f rows/s" +
      f" | processed ${p.processedRowsPerSecond}%7.1f rows/s | took ${p.batchDuration}%5d ms | offsets $offsets$state")
  }
}
