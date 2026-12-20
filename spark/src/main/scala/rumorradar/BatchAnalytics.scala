package rumorradar

import java.io.{File, PrintWriter}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Batch job: Spark SQL over the data the streaming queries STORED in MongoDB (read with the MongoDB Spark Connector).
  *
  * Reads collections posts, claims, claim_windows, alerts, q1_batches and answers, with SQL:
  *   top_claims        which debunked claims are recycled the most (posts, distinct accounts) + JOIN claims (text, link)
  *   by_source         which fact-checking platform's debunks come back most often
  *   status_by_type    how Q1 decided: known_rumor / likely_rumor / unknown / duplicate, per post type
  *   peak_windows      for each top claim: its busiest 10-minute window (from Q2's claim_windows)
  *   hll_check         Q2's HyperLogLog account counts vs an EXACT count(DISTINCT) recomputed from the stored posts,
  *                     with the same 10-min / 1-min sliding windows
  *   throughput        Q1 micro-batches: posts per batch, batch duration, latency (from q1_batches)
  * Each answer is written back to MongoDB `insights` as one document {_id: name, rows: [...]}: the dashboard reads them.
  *
  * Run:  bash spark/submit.sh rumorradar.BatchAnalytics            (newest run; run=r3 for another one)
  */
object BatchAnalytics {

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-BatchAnalytics", opt + ("partitions" -> "8"))
    // the newest run, or the one given with run=r3
    run(spark, Runs.latest(Common.mongoUri(opt)).map(r => Map("run" -> r)).getOrElse(Map.empty) ++ opt, writeCsv = true)
    spark.stop()
  }

  /** Also called by RunAll ("Run Spark SQL" in the dashboard), next to the running stream. */
  def run(spark: SparkSession, opt: Map[String, String], writeCsv: Boolean = false): Unit = {
    val uri = Common.mongoUri(opt)

    def load(name: String): DataFrame = spark.read.format("mongodb")
      .option("spark.mongodb.connection.uri", uri)
      .option("spark.mongodb.database", MongoSide.Database)
      .option("spark.mongodb.collection", if (name == "claims") name else Runs.coll(opt, name))
      .option("sampleSize", "20000")            // schema is inferred from a sample of the documents
      .load()
    Seq("posts", "claims", "claim_windows", "q1_batches").foreach(n => load(n).createOrReplaceTempView(n))
    spark.table("posts").cache()
    println(s">>> stored data: ${spark.table("posts").count()} posts, ${spark.table("claims").count()} claims, " +
      s"${spark.table("claim_windows").count()} claim windows")

    val insights = Seq(
      "top_claims" -> """
        SELECT p.match.claim_id                    AS claim_id,
               COUNT(*)                            AS posts,
               COUNT(DISTINCT p.author_id)         AS accounts,
               ROUND(AVG(p.match.similarity), 3)   AS avg_similarity,
               MIN(p.event_time)                   AS first_seen,
               MAX(p.event_time)                   AS last_seen,
               c.claim, c.label, c.source, c.source_url
        FROM posts p JOIN claims c ON c.claim_id = p.match.claim_id
        WHERE p.status = 'known_rumor'
        GROUP BY p.match.claim_id, c.claim, c.label, c.source, c.source_url
        ORDER BY accounts DESC
        LIMIT 20""",

      "by_source" -> """
        SELECT c.source,
               COUNT(*)                         AS posts,
               COUNT(DISTINCT c.claim_id)       AS claims_recycled,
               COUNT(DISTINCT p.author_id)      AS accounts
        FROM posts p JOIN claims c ON c.claim_id = p.match.claim_id
        WHERE p.status = 'known_rumor'
        GROUP BY c.source
        ORDER BY posts DESC""",

      "status_by_type" -> """
        SELECT status, type, COUNT(*) AS posts,
               ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS percent
        FROM posts
        WHERE status IS NOT NULL
        GROUP BY status, type
        ORDER BY posts DESC""",

      "peak_windows" -> """
        WITH ranked AS (
          SELECT claim_id, window_start, window_end, posts, accounts,
                 ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY accounts DESC, window_start) AS rk
          FROM claim_windows)
        SELECT r.claim_id, r.window_start, r.window_end, r.posts, r.accounts, c.claim, c.source
        FROM ranked r JOIN claims c ON c.claim_id = r.claim_id
        WHERE r.rk = 1
        ORDER BY r.accounts DESC
        LIMIT 20""",

      // exact distinct accounts per (claim, sliding window) from the stored posts, joined with Q2's HLL estimate
      "hll_check" -> """
        WITH exact AS (
          SELECT p.match.claim_id AS claim_id, w.start AS window_start,
                 COUNT(DISTINCT p.author_id) AS exact_accounts
          FROM (SELECT *, window(event_time, '10 minutes', '1 minute') AS w FROM posts WHERE status = 'known_rumor') p
          GROUP BY p.match.claim_id, w.start)
        SELECT e.claim_id, e.window_start, e.exact_accounts, cw.accounts AS hll_accounts,
               cw.accounts - e.exact_accounts AS diff,
               ROUND((cw.accounts - e.exact_accounts) / e.exact_accounts, 4) AS rel_error
        FROM exact e JOIN claim_windows cw ON cw.claim_id = e.claim_id AND cw.window_start = e.window_start
        WHERE e.exact_accounts >= 20
        ORDER BY e.exact_accounts DESC""",

      "throughput" -> """
        SELECT COUNT(*)                                         AS batches,
               SUM(posts)                                       AS posts,
               ROUND(AVG(posts), 1)                             AS avg_posts_per_batch,
               ROUND(PERCENTILE_APPROX(duration_ms, 0.5), 0)    AS median_batch_ms,
               ROUND(PERCENTILE_APPROX(latency_p50_ms, 0.5), 0) AS median_latency_ms,
               SUM(duplicates)                                  AS duplicates_skipped
        FROM q1_batches WHERE batch_id > 2""")

    insights.foreach { case (name, sql) =>
      val t0 = System.currentTimeMillis()
      val df = spark.sql(sql).cache()
      val n = df.count()
      val ms = System.currentTimeMillis() - t0
      println(s">>> insight $name ($n rows, $ms ms)")
      df.show(10, truncate = 60)
      save(df, name, sql.stripMargin.trim, ms, uri, Runs.coll(opt, "insights"))
      if (name == "hll_check" && writeCsv) summarizeHll(df)
      df.unpersist()
    }
    spark.table("posts").unpersist()
  }

  /** One document per insight: {_id: name, rows: [ ...all rows as sub-documents... ], sql, ms, computed_at}. */
  private def save(df: DataFrame, name: String, sql: String, ms: Long, uri: String, collection: String): Unit =
    df.agg(collect_list(struct(df.columns.map(col): _*)).as("rows"))
      .withColumn("_id", lit(name))
      .withColumn("sql", lit(sql)).withColumn("ms", lit(ms))        // the dashboard shows the query and its time
      .withColumn("computed_at", current_timestamp())
      .write.format("mongodb").mode("append")      // same _id -> replaced
      .option("spark.mongodb.connection.uri", uri)
      .option("spark.mongodb.database", MongoSide.Database)
      .option("spark.mongodb.collection", collection)
      .save()

  /** HLL in the real stream: error over all windows with >= 20 accounts -> evaluation/results/hll_stream_check.csv */
  private def summarizeHll(df: DataFrame): Unit = {
    val r = df.agg(count(lit(1)), avg(abs(col("rel_error"))), max(abs(col("rel_error"))), avg(col("rel_error"))).head()
    if (r.getLong(0) == 0) return
    val line = f"${r.getLong(0)},${r.getDouble(1)}%.5f,${r.getDouble(2)}%.5f,${r.getDouble(3)}%.5f"
    println(f">>> HLL in the stream vs exact on stored posts: ${r.getLong(0)} windows, mean |error| ${r.getDouble(1) * 100}%.2f%%, " +
      f"max |error| ${r.getDouble(2) * 100}%.2f%%, mean error ${r.getDouble(3) * 100}%+.2f%%")
    new File("evaluation/results").mkdirs()
    val w = new PrintWriter(new File("evaluation/results/hll_stream_check.csv"), "UTF-8")
    try { w.println("windows,mean_abs_rel_error,max_abs_rel_error,mean_rel_error"); w.println(line) } finally w.close()
  }
}
