package rumorradar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Smoke test: Spark can start and read the AraFacts sample with Spark SQL.
  * Run (from spark/):  sbt "runMain rumorradar.DataCheck"
  */
object DataCheck {
  def main(args: Array[String]): Unit = {
    val path = if (args.nonEmpty) args(0) else "data/samples/arafacts/AraFacts_sample.csv"

    val spark = SparkSession.builder()
      .appName("RumorRadar-DataCheck")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // multiLine: some claims contain line breaks inside quotes
    val claims = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv(path)

    println(s"Rows: ${claims.count()}")
    claims.groupBy("normalized_label").count().orderBy(desc("count")).show(truncate = false)
    claims.select("ClaimID", "source", "claim").show(3, truncate = 80)

    spark.stop()
  }
}
