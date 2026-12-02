package rumorradar

import org.apache.spark.ml.feature.{HashingTF, MinHashLSH, MinHashLSHModel}
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._

import scala.util.hashing.MurmurHash3

/** MinHash LSH matching of posts to known (debunked) claims.
  *
  * Text -> set of words -> 80 MinHash values -> 20 bands of 4 values each.
  * A post becomes a CANDIDATE for a claim if at least one band is identical (all 4 values equal).
  * P(candidate) = 1 - (1 - J^4)^20, which jumps around J = (1/20)^(1/4) ≈ 0.47.
  * Spark's MinHashLSH alone uses r = 1 (OR only), so we compute the 80 hashes with it and do the banding ourselves.
  * For candidates only, we compute the exact Jaccard similarity and keep the best claim per post.
  */
object ClaimMatcher {
  val Bands       = 20                // b
  val RowsPerBand = 4                 // r
  val NumHashes   = Bands * RowsPerBand
  val Seed        = 2026L

  val ModelPath  = "models/minhash_lsh"
  val ClaimsPath = "models/claim_index"     // claim_id, tokens, label
  val BandsPath  = "models/claim_bands"     // claim_id, band, key

  // Very common Arabic words (already normalized: ى->ي, ة->ه, أ->ا). They make unrelated texts look similar.
  val StopWords: Set[String] = Set(
    "في", "من", "علي", "الي", "عن", "ان", "او", "ثم", "مع", "هذا", "هذه", "ذلك", "تلك", "التي", "الذي", "الذين",
    "كان", "كانت", "يكون", "قد", "لا", "ما", "لم", "لن", "هو", "هي", "هم", "انه", "انها", "بعد", "قبل", "عند",
    "كل", "بين", "حتي", "اذا", "و", "يا", "تم", "ايضا", "غير", "منذ", "وفي", "ومن", "وعلي", "به", "بها", "له",
    "لها", "فيه", "فيها", "منه", "منها", "عليه", "عليها", "الا", "اي", "لقد", "وقد", "وهو", "وهي", "ولا", "اما")

  /** normalized text -> distinct words, without stop words and 1-letter tokens. Example:
    * "انتشر خبر ان الصين تقتل المصابين" -> [انتشر, خبر, الصين, تقتل, المصابين] */
  def tokens(textNorm: Column): Column = {
    val words = split(textNorm, " ")
    array_distinct(filter(words, w => length(w) > 1 && !w.isin(StopWords.toSeq: _*)))
  }

  // Set of words -> sparse binary vector (needed by MinHashLSH). Stateless: same mapping for claims and posts.
  val hashingTF: HashingTF = new HashingTF()
    .setInputCol("tokens").setOutputCol("features").setNumFeatures(1 << 18).setBinary(true)

  def newLsh(): MinHashLSH = new MinHashLSH()
    .setNumHashTables(NumHashes).setSeed(Seed).setInputCol("features").setOutputCol("hashes")

  /** 80 hash values -> 20 band keys (one number per band of 4 values). */
  val bandKeys: UserDefinedFunction = udf { hs: Seq[Vector] =>
    hs.map(_(0).toLong).grouped(RowsPerBand).map(g => MurmurHash3.seqHash(g)).toSeq
  }

  /** Add (band, key) rows: one row per band. */
  def toBands(hashed: DataFrame, idCol: String): DataFrame =
    hashed.select(col(idCol), posexplode(bandKeys(col("hashes"))).as(Seq("band", "key")))

  /** Exact Jaccard of two word sets: |A ∩ B| / |A ∪ B| */
  def jaccard(a: Column, b: Column): Column =
    size(array_intersect(a, b)).cast("double") / size(array_union(a, b))

  /** What Q1 loads once at start-up. */
  case class Index(model: MinHashLSHModel, claims: DataFrame, bands: DataFrame)

  def loadIndex(spark: SparkSession): Index = {
    val claims = spark.read.parquet(ClaimsPath).cache()
    val bands  = spark.read.parquet(BandsPath).cache()
    println(s">>> claim index loaded: ${claims.count()} claims, ${bands.count()} band rows")
    Index(MinHashLSHModel.load(ModelPath), claims, bands)
  }

  /** posts (with post_id, text_norm) -> same rows + `match` {claim_id, similarity, claim_label} (null if no candidate)
    * + `matched` (similarity >= minSim). Works on a static DataFrame, i.e. inside foreachBatch. */
  def matchPosts(posts: DataFrame, index: Index, minSim: Double): DataFrame = {
    val withTokens = posts.select(col("post_id"), tokens(col("text_norm")).as("tokens"))
      .where(size(col("tokens")) > 0)                       // MinHash needs at least one word
    val hashed = index.model.transform(hashingTF.transform(withTokens))

    // 1) candidates: same key in the same band (join instead of comparing every post with every claim)
    val candidates = toBands(hashed, "post_id")
      .join(broadcast(index.bands), Seq("band", "key"))
      .select("post_id", "claim_id").distinct()

    // 2) exact Jaccard for the candidates only, keep the best claim per post
    val best = candidates
      .join(withTokens, "post_id")
      .join(broadcast(index.claims.select(col("claim_id"), col("tokens").as("claim_tokens"), col("label"))), "claim_id")
      .withColumn("similarity", round(jaccard(col("tokens"), col("claim_tokens")), 4))
      .groupBy("post_id")
      .agg(max_by(struct(col("claim_id"), col("similarity"), col("label").as("claim_label")), col("similarity")).as("match"))

    posts.join(best, Seq("post_id"), "left")
      .withColumn("matched", coalesce(col("match.similarity") >= minSim, lit(false)))
  }
}
