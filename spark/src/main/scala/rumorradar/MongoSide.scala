package rumorradar

import com.mongodb.client.{MongoClient, MongoClients, MongoCollection}
import com.mongodb.client.model.ReplaceOptions
import org.bson.Document

/** Small driver-side MongoDB access (Java driver), outside the Spark connector:
  *   - read the settings the dashboard changes while the system runs (thresholds)
  *   - write one metrics document per micro-batch (the dashboard shows throughput and latency from them)
  * The processed DATA (posts, windows, alerts) is always written with the MongoDB Spark Connector.
  *
  * Collection `settings`:
  *   {_id: "pipeline", min_similarity: 0.5, likely_rumor: 0.7}   read by Q1 every batch
  *   {_id: "alerts",   alert_accounts: 50}                        read by Q2 every batch
  */
object MongoSide {
  val Database = "rumor_radar"

  private var client: MongoClient = _            // one client for the whole run: a new connection per batch costs time
  private def db(uri: String) = synchronized {
    if (client == null) client = MongoClients.create(uri)
    client.getDatabase(Database)
  }

  def collection(uri: String, name: String): MongoCollection[Document] = db(uri).getCollection(name)

  /** settings._id = id, field -> number, or `default` if missing / MongoDB not reachable. */
  def setting(uri: String, id: String, field: String, default: Double): Double =
    try {
      val doc = db(uri).getCollection("settings").find(new Document("_id", id)).first()
      if (doc == null || doc.get(field) == null) default else doc.get(field).asInstanceOf[Number].doubleValue()
    } catch { case _: Exception => default }

  /** One document per micro-batch into `collection` (e.g. q1_batches), keyed by query + batch id. */
  def writeMetrics(uri: String, collection: String, query: String, batchId: Long, fields: Map[String, Any]): Unit =
    try {
      val doc = new Document("_id", s"$query-${System.currentTimeMillis()}-$batchId")
        .append("query", query).append("batch_id", batchId).append("at", new java.util.Date())
      fields.foreach { case (k, v) => doc.append(k, v) }
      db(uri).getCollection(collection).replaceOne(new Document("_id", doc.get("_id")), doc, new ReplaceOptions().upsert(true))
    } catch { case e: Exception => println(s">>> WARNING: metrics not written: ${e.getMessage}") }
}
