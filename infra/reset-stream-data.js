// Empty the collections the streaming queries fill, for a clean demo or measurement run.
// Keeps `claims` (built once by BuildClaimIndex) and `settings` (dashboard thresholds).
// Run:  docker exec -i rr-mongodb mongosh rumor_radar < infra/reset-stream-data.js
// Also delete the Spark checkpoints (offsets, window state, Bloom filter):  rm -rf checkpoints
db = db.getSiblingDB("rumor_radar");
["posts", "claim_windows", "alerts", "q1_batches", "q2_batches", "insights"].forEach(function (c) {
  print(c + ": deleted " + db[c].deleteMany({}).deletedCount);
});
