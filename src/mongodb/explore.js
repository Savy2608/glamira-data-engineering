// Read-only exploration of countly.summary. Prints counts and types, not raw personal values.
// Usage on the VM: source ~/.glamira_mongo.env && mongosh "$MONGO_URI" --quiet --file src/mongodb/explore.js
const c = db.getSiblingDB("countly").summary;
print("collections:", db.getSiblingDB("countly").getCollectionNames().join(", "));
print("documents:", c.estimatedDocumentCount(), "(v1 reference: 41432473)");
print("indexes:", c.getIndexes().map((i) => i.name).join(", "));

print("\nevents by type (v1 reference: 27 types)");
c.aggregate([{ $group: { _id: "$collection", n: { $sum: 1 } } }, { $sort: { n: -1 } }], { allowDiskUse: true })
  .forEach((r) => print(r._id, r.n));

print("\nfields and types in a 10,000-document sample");
c.aggregate([
  { $sample: { size: 10000 } },
  { $project: { f: { $objectToArray: "$$ROOT" } } }, { $unwind: "$f" },
  { $group: { _id: { field: "$f.k", type: { $type: "$f.v" } }, n: { $sum: 1 } } },
  { $sort: { "_id.field": 1, n: -1 } },
]).forEach((r) => print(r._id.field, r._id.type, r.n));

print("\nproduct ID coverage for one course event (uses the index on collection)");
c.aggregate([
  { $match: { collection: "add_to_cart_action" } },
  { $group: { _id: null, events: { $sum: 1 }, with_product_id: { $sum: { $cond: [{ $gt: ["$product_id", null] }, 1, 0] } } } },
]).forEach((r) => print("events", r.events, "with product_id", r.with_product_id));
