package rumorradar

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.Trigger

/** Diagnostic: where does the fixed per-batch time go?
  *  1) file test: 20 x (create small file + rename) on the local checkpoint file system, the same operations
  *     Spark does for every checkpoint/state commit. On Windows each may start winutils.exe.
  *  2) stream test: a query that ONLY reads Kafka `posts` and counts rows (no parsing, no matching, no state).
  *     If this is already slow, Kafka reading / checkpointing is the bottleneck, not our processing.
  *
  * Run (from spark/):  sbt "runMain rumorradar.KafkaReadBench seconds=60"   (replayer running)
  * Options: bootstrap=localhost:9092  trigger=2  seconds=60  topic=posts
  */
object KafkaReadBench {
  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-KafkaReadBench", opt)

    // 1) checkpoint-like file operations
    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)
    val dir = new Path("checkpoints/fs-bench"); fs.delete(dir, true); fs.mkdirs(dir)
    val t0 = System.nanoTime()
    (1 to 20).foreach { i =>
      val tmp = new Path(dir, s".tmp-$i"); val out = fs.create(tmp); out.write("x".getBytes); out.close()
      fs.rename(tmp, new Path(dir, s"$i"))
    }
    println(f">>> file test: ${(System.nanoTime() - t0) / 1e6 / 20}%.1f ms per create+rename (local checkpoint FS)")

    // 2) read-only streaming query
    val ckpt = "checkpoints/kafka-read-bench"; fs.delete(new Path(ckpt), true)
    val q = Common.kafkaTopic(spark, opt, opt.getOrElse("topic", "posts"))
      .writeStream.foreachBatch { (batch: DataFrame, batchId: Long) =>
        val t = System.currentTimeMillis(); val n = batch.count()
        println(f">>> [read] batch $batchId%4d | $n%6d rows | count ${System.currentTimeMillis() - t}%5d ms")
        ()
      }
      .option("checkpointLocation", ckpt)
      .trigger(Trigger.ProcessingTime(s"${opt.getOrElse("trigger", "2")} seconds"))
      .queryName("read")
      .start()
    q.awaitTermination(opt.getOrElse("seconds", "60").toLong * 1000); q.stop(); spark.stop()
  }
}
