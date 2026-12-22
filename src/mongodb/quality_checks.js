// Read-only quality checks on MongoDB. Prints aggregates as JSON, never raw personal values.
// Usage on the VM, after process_ip_locations.py:
//   source ~/.glamira_mongo.env && mongosh "$MONGO_URI" --quiet --file src/mongodb/quality_checks.js
const d = db.getSiblingDB("countly");
const num = (x) => (x === null || x === undefined ? 0 : Number(x));
const missing = (f) => ({ $sum: { $cond: [{ $gt: [f, null] }, 0, 1] } });

const summary = d.summary.aggregate([{ $group: {
  _id: null, documents: { $sum: 1 }, first_ts: { $min: "$time_stamp" }, last_ts: { $max: "$time_stamp" },
  missing_collection: missing("$collection"), missing_ip: missing("$ip"), missing_time_stamp: missing("$time_stamp"),
} }], { allowDiskUse: true }).toArray()[0];
delete summary._id;
for (const k of Object.keys(summary)) summary[k] = num(summary[k]);

const events = {};
d.summary.aggregate([{ $group: { _id: "$collection", n: { $sum: 1 } } }, { $sort: { _id: 1 } }])
  .forEach((r) => { events[r._id] = num(r.n); });

const geo = {};
d.ip_locations.aggregate([
  { $group: { _id: "$geo_status", ips: { $sum: 1 }, events: { $sum: "$event_count" } } }, { $sort: { _id: 1 } },
]).forEach((r) => { geo[r._id] = { ips: num(r.ips), events: num(r.events) }; });

print(JSON.stringify({ summary, events, ip_locations: { documents: d.ip_locations.countDocuments({}), geo } }, null, 2));
