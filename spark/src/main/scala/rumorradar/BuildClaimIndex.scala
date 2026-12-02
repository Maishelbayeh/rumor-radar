package rumorradar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Batch job (run once, before Q1): AraFacts claims -> MinHash LSH index + MongoDB `claims`.
  *
  * Run (from spark/):  sbt "runMain rumorradar.BuildClaimIndex"
  * Options: csv=data/raw/arafacts/AraFacts.csv  mongo=mongodb://localhost:27018
  * Output:  models/minhash_lsh, models/claim_index, models/claim_bands, MongoDB rumor_radar.claims
  */
object BuildClaimIndex {
  import ClaimMatcher._

  def main(args: Array[String]): Unit = {
    val opt = args.map(_.split("=", 2)).collect { case Array(k, v) => k -> v }.toMap
    val csvPath  = opt.getOrElse("csv", "data/raw/arafacts/AraFacts.csv")
    val mongoUri = opt.getOrElse("mongo", "mongodb://localhost:27018")

    val spark = SparkSession.builder().appName("RumorRadar-BuildClaimIndex").master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "8")      // small data: 8 partitions, not the default 200
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val t0 = System.nanoTime()

    // 1) Read + clean the claims (Spark SQL / DataFrames)
    val claimsAll = spark.read.option("header", "true").option("multiLine", "true").option("escape", "\"")
      .csv(csvPath)
      .where(col("ClaimID").isNotNull && col("claim").isNotNull)
      .select(
        col("ClaimID").as("claim_id"),
        trim(col("claim")).as("claim"),
        col("normalized_label").as("label"),
        col("source"), col("source_url"), col("date"),
        col("normalized_category").as("category"))
      .dropDuplicates("claim_id")
      .withColumn("text_norm", ArabicText.normalize(col("claim")))
      .withColumn("tokens", tokens(col("text_norm")))
      .cache()
    // claims with no usable word after normalization cannot be hashed -> report them, then drop
    claimsAll.where(size(col("tokens")) === 0).select("claim_id", "claim").show(truncate = false)
    val claims = claimsAll.where(size(col("tokens")) > 0).cache()
    println(s">>> claims: ${claims.count()}")
    claims.groupBy("label").count().orderBy(desc("count")).show(truncate = false)

    // 2) MinHash: 80 hash functions (fit only draws the random hash functions, using the fixed seed)
    val vectors = hashingTF.transform(claims)
    val model   = newLsh().fit(vectors)
    val hashed  = model.transform(vectors)
    val bands   = toBands(hashed, "claim_id").cache()
    println(s">>> band rows: ${bands.count()}  (= claims x $Bands bands)")

    // 3) Save for Q1
    model.write.overwrite().save(ModelPath)
    claims.select("claim_id", "tokens", "label").write.mode("overwrite").parquet(ClaimsPath)
    bands.write.mode("overwrite").parquet(BandsPath)

    // 4) MongoDB `claims` (referenced from posts by claim_id; the dashboard shows text + debunk link)
    claims.select(col("claim_id").as("_id"), col("claim_id"), col("claim"), col("label"), col("source"),
        col("source_url"), col("date"), col("category"))
      .write.format("mongodb").mode("overwrite")
      .option("spark.mongodb.connection.uri", mongoUri)
      .option("spark.mongodb.database", "rumor_radar")
      .option("spark.mongodb.collection", "claims")
      .save()
    println(f">>> index built + saved in ${(System.nanoTime() - t0) / 1e9}%.1f s")

    // 5) Sanity check A: every claim, used as a query, must find itself (similarity 1.0)
    val self = matchPosts(claims.select(col("claim_id").as("post_id"), col("text_norm")), buildIndex(spark, model, claims, bands), 0.5)
    val found = self.where(col("match.claim_id") === col("post_id") || col("match.similarity") === 1.0).count()
    println(s">>> self-match: $found / ${claims.count()} claims find themselves (or an identical claim)")

    // 6) Sanity check B: near-duplicate claims across DIFFERENT fact-checking platforms (same rumor, several debunks)
    val src = claims.select("claim_id", "source", "tokens")
    val pairs = bands.as("a").join(bands.as("b"), Seq("band", "key"))
      .where(col("a.claim_id") < col("b.claim_id"))
      .select(col("a.claim_id").as("id1"), col("b.claim_id").as("id2")).distinct()
      .join(src.toDF("id1", "src1", "tok1"), "id1").join(src.toDF("id2", "src2", "tok2"), "id2")
      .withColumn("jaccard", round(jaccard(col("tok1"), col("tok2")), 3))
      .where(col("src1") =!= col("src2") && col("jaccard") >= 0.5)
    println(s">>> claim pairs from different platforms with Jaccard >= 0.5: ${pairs.count()}")
    pairs.join(claims.select(col("claim_id").as("id1"), col("claim").as("claim1")), "id1")
      .join(claims.select(col("claim_id").as("id2"), col("claim").as("claim2")), "id2")
      .select(col("src1"), col("src2"), col("jaccard"), substring(col("claim1"), 1, 45).as("claim1"),
        substring(col("claim2"), 1, 45).as("claim2"))
      .orderBy(desc("jaccard")).show(5, truncate = false)

    spark.stop()
  }
}
