// SafeNest telemetry in MongoDB (report section 6.1) - run with mongosh against the 3-member in-country replica set:
//
//   docker exec safenest-lab-mongo-1 mongosh --quiet --eval "var N=4000000, GROUP=1" /lab_scripts/telemetry.js
//
// Steps: (1) indexes, (2) CRUD, (3) duplicate rejection (E11000), (4) the 4,000,000-event load (seeded, ~6% late,
// ~6% duplicate deliveries), (5) the three queries Q1-Q3 with timings.
// Replication: events are written with w:"majority" (N=3, W=2) and read at readConcern "majority" (R=2, R+W>N);
// agent heartbeats use w:1 (loss is tolerable).
var N = (typeof N === "undefined") ? 4000000 : N;
var GROUP = (typeof GROUP === "undefined") ? 1 : GROUP;
var LOAD = (typeof LOAD === "undefined") ? true : LOAD;

const sdb = db.getSiblingDB("safenest_lab");
const events = sdb.getCollection("events", {});
const W2 = { writeConcern: { w: "majority" } };

function timeit(label, fn) {
  const t0 = Date.now(); const r = fn(); const ms = Date.now() - t0;
  print("  " + label + ": " + ms + " ms"); return { r, ms };
}

// ------------------------------------------------------------------ 1. indexes
print("== 1. indexes");
events.drop();
sdb.createCollection("events");
events.createIndex({ event_id: 1 }, { unique: true });
events.createIndex({ client_id: 1, event_time: -1 });
printjson(events.getIndexes().map(i => i.name));

// ------------------------------------------------------------------ 2. CRUD
print("== 2. CRUD");
const sample = { event_id: 812345, client_id: 101, database_id: 401, type: "agent_retry",
  event_time: ISODate("2026-12-15T00:14:05Z"), received_time: ISODate("2026-12-15T00:19:40Z"),
  details: { reason: "network_loss", attempt: 2 } };
printjson(events.insertOne(sample, W2).acknowledged);
printjson(events.findOne({ event_id: 812345 }, { _id: 0 }));
printjson(events.updateOne({ event_id: 812345 }, { $set: { "details.attempt": 3 } }).modifiedCount);
printjson(events.findOne({ event_id: 812345 }, { _id: 0, details: 1 }));
printjson(events.deleteOne({ event_id: 812345 }).deletedCount);

// ------------------------------------------------------------------ 3. duplicate
print("== 3. duplicate insert");
events.insertOne(sample, W2);
const before = events.countDocuments({});
const t0d = Date.now();
try { events.insertOne(sample, W2); print("  NOT rejected (unexpected)"); }
catch (e) { print("  rejected after " + (Date.now() - t0d) + " ms: " + (e.codeName || "DuplicateKey") + " code " + e.code + " - " + e.message.slice(0, 110)); }
print("  document count unchanged: " + (events.countDocuments({}) === before) + " (" + before + ")");
events.deleteOne({ event_id: 812345 });

// ------------------------------------------------------------------ 4. load
if (LOAD) {
  print("== 4. load " + N + " events (seed = group " + GROUP + ")");
  // small deterministic PRNG (mulberry32): the same group number gives the same data every run
  const st = { a: (GROUP * 2654435761) >>> 0 };
  const rnd = () => { st.a = (st.a + 0x6D2B79F5) | 0; let t = Math.imul(st.a ^ (st.a >>> 15), 1 | st.a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
  const TYPES = ["agent_heartbeat", "backup_started", "backup_completed", "log_segment_received", "agent_retry",
                 "restore_started", "restore_completed", "checksum_failed", "audit_login", "audit_config_change"];
  const P = [0.35, 0.12, 0.12, 0.20, 0.08, 0.02, 0.02, 0.01, 0.04, 0.04];
  const pickType = () => { let u = rnd(), c = 0; for (let i = 0; i < P.length; i++) { c += P[i]; if (u < c) return TYPES[i]; } return TYPES[0]; };
  const NCLIENT = 5000, TOP = 50, NDB = 20000;
  const t00 = Date.now(), DAY = 86400000, now = Date.now(), span = 120 * DAY;
  let batch = [], hb = [], inserted = 0, dups = 0, late = 0;
  const flush = (docs, wc) => {
    if (!docs.length) return;
    try { inserted += events.insertMany(docs, { ordered: false, writeConcern: wc }).insertedIds ? docs.length : 0; }
    catch (e) { const n = (e.writeErrors || []).length; dups += n; inserted += docs.length - n; }
  };
  for (let i = 1; i <= N; i++) {
    const client = rnd() < 0.40 ? 1 + Math.floor(rnd() * TOP) : TOP + 1 + Math.floor(rnd() * (NCLIENT - TOP));
    const et = new Date(now - Math.floor(rnd() * span));
    const isLate = rnd() < 0.06; if (isLate) late++;
    const rt = new Date(et.getTime() + (isLate ? 901000 + Math.floor(rnd() * 20000000) : Math.floor(rnd() * 4000)));
    const type = pickType();
    const d = { event_id: i, client_id: client, database_id: 1 + Math.floor(rnd() * NDB), type: type, event_time: et, received_time: rt,
                details: type === "agent_retry" ? { reason: "network_loss", attempt: 1 + Math.floor(rnd() * 4) } : {} };
    (type === "agent_heartbeat" ? hb : batch).push(d);
    if (rnd() < 0.06) (type === "agent_heartbeat" ? hb : batch).push(Object.assign({}, d));      // duplicate delivery after a retry
    if (batch.length >= 10000) { flush(batch, { w: "majority" }); batch = []; }
    if (hb.length >= 10000) { flush(hb, { w: 1 }); hb = []; }
    if (i % 500000 === 0) print("  " + i + " events generated, " + Math.round((Date.now() - t00) / 1000) + " s");
  }
  flush(batch, { w: "majority" }); flush(hb, { w: 1 });
  const secs = (Date.now() - t00) / 1000;
  print("  generated " + N + " events (+ ~6% duplicate deliveries); stored " + events.countDocuments({}) + "; duplicates rejected by the unique event_id index: " + dups);
  print("  load time " + secs.toFixed(0) + " s = " + Math.round(N / secs) + " events/s; late (>15 min) among distinct events: " + late + " (" + (100 * late / N).toFixed(1) + " %)");
}

// ------------------------------------------------------------------ 5. queries
print("== 5. queries (readConcern majority, " + events.estimatedDocumentCount() + " documents)");
const RC = { readConcern: { level: "majority" } };
const q1 = timeit("Q1 retries by client (aggregation)", () => events.aggregate([{ $match: { type: "agent_retry" } },
  { $group: { _id: "$client_id", n: { $sum: 1 } } }, { $sort: { n: -1 } }, { $limit: 5 }], Object.assign({ allowDiskUse: true }, RC)).toArray());
printjson(q1.r);
print("  agent_retry share of events: " + (100 * events.countDocuments({ type: "agent_retry" }) / events.estimatedDocumentCount()).toFixed(1) + " %");
const q2 = timeit("Q2 late-arrival share (aggregation)", () => events.aggregate([{ $project: { late: { $gt: [{ $subtract: ["$received_time", "$event_time"] }, 9e5] } } },
  { $group: { _id: "$late", n: { $sum: 1 } } }], Object.assign({ allowDiskUse: true }, RC)).toArray());
printjson(q2.r);
const q3 = timeit("Q3 latest 5 events of client 7 (compound index)", () => events.find({ client_id: 7 }).readConcern("majority").sort({ event_time: -1 }).limit(5).toArray());
print("  " + q3.r.length + " documents, newest first: " + q3.r.map(d => d.event_time.toISOString()).join(" > "));
const ex = events.find({ client_id: 7 }).sort({ event_time: -1 }).limit(5).explain("executionStats").executionStats;
print("  Q3 plan: " + JSON.stringify(events.find({ client_id: 7 }).sort({ event_time: -1 }).limit(5).explain().queryPlanner.winningPlan.inputStage || events.find({ client_id: 7 }).sort({ event_time: -1 }).limit(5).explain().queryPlanner.winningPlan).slice(0, 160));
print("  Q3 docs examined " + ex.totalDocsExamined + ", keys examined " + ex.totalKeysExamined);
print("== replica set");
printjson(rs.status().members.map(m => ({ name: m.name, state: m.stateStr, lagSecs: m.optimeDate ? (rs.status().date - m.optimeDate) / 1000 : null })));
