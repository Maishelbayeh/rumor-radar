// Runs once, when the MongoDB volume is empty. Creates the collections and indexes.
db = db.getSiblingDB("rumor_radar");

db.createCollection("claims");          // known claims from AraFacts (label + debunk link)
db.createCollection("posts");           // every post with its match embedded {claim_id, similarity, probability}
db.createCollection("claim_windows");   // Q2 output: per claim, per 10-min window

// The dashboard asks: "spread curve of claim X" -> filter by claim_id, sort by window_start.
db.claim_windows.createIndex({ claim_id: 1, window_start: 1 }, { unique: true });
// The dashboard polls for the result of a post it just published.
db.posts.createIndex({ post_id: 1 }, { unique: true });
