"""Agent telemetry / audit events (section 5.3).

MongoDB is the documented store: a unique index on event_id removes duplicates,
and keeping both event_time and received_time identifies late records.
When MONGO_URI is not set (or MongoDB is unreachable) the same interface is
served from a PostgreSQL table so the project still runs on a single database.
"""
import datetime as dt
import hashlib
import secrets

from . import config, db


def _parse(ts):
    if isinstance(ts, dt.datetime):
        return ts if ts.tzinfo else ts.replace(tzinfo=dt.timezone.utc)
    return dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))


def event_key(value=None):
    """event_id is a 62-bit integer (report 6.1: event_id: 812345). Agents normally send their
    own id; a string that is not a number is mapped to a stable integer, so a retry of the same
    text is still recognised as a duplicate."""
    if value is None:
        return secrets.randbits(62)
    if isinstance(value, int):
        return value
    s = str(value)
    if s.lstrip("-").isdigit():
        return int(s)
    return int.from_bytes(hashlib.sha1(s.encode()).digest()[:8], "big") >> 2


def new_event(client_id, database_id, type_, event_time=None, received_time=None, details=None,
              event_id=None):
    now = dt.datetime.now(dt.timezone.utc)
    return {
        "event_id": event_key(event_id),
        "client_id": client_id,
        "database_id": database_id,
        "type": type_,
        "event_time": _parse(event_time or now),
        "received_time": _parse(received_time or now),
        "details": details or {},
    }


class MongoStore:
    backend = "mongodb"

    def __init__(self, uri, dbname):
        import pymongo
        self._pymongo = pymongo
        from pymongo.read_concern import ReadConcern
        # report 5.2: N=3, W=2, R=2 -> majority write concern and majority read concern
        self.client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=2500, w="majority")
        self.client.admin.command("ping")
        self.col = self.client[dbname].get_collection("events", read_concern=ReadConcern("majority"))
        self.col.create_index("event_id", unique=True)
        self.col.create_index([("client_id", 1), ("event_time", -1)])

    def insert_many(self, events):
        """Returns (inserted, duplicates). Out-of-order input is fine."""
        if not events:
            return 0, 0
        try:
            res = self.col.insert_many(events, ordered=False)
            return len(res.inserted_ids), 0
        except self._pymongo.errors.BulkWriteError as e:
            dup = sum(1 for x in e.details.get("writeErrors", []) if x.get("code") == 11000)
            other = len(e.details.get("writeErrors", [])) - dup
            if other:
                raise
            return e.details.get("nInserted", 0), dup

    def count(self):
        return self.col.estimated_document_count()

    def stats(self):
        late_expr = {"$expr": {"$gt": [{"$subtract": ["$received_time", "$event_time"]},
                                       config.LATE_SECONDS * 1000]}}
        by_type = {d["_id"]: d["n"] for d in
                   self.col.aggregate([{"$group": {"_id": "$type", "n": {"$sum": 1}}}])}
        return {"backend": self.backend, "total": self.count(),
                "late": self.col.count_documents(late_expr), "by_type": by_type}

    def recent(self, client_id=None, limit=20):
        q = {"client_id": client_id} if client_id is not None else {}
        out = []
        for d in self.col.find(q, {"_id": 0}).sort("event_time", -1).limit(limit):
            d["event_time"] = d["event_time"].isoformat()
            d["received_time"] = d["received_time"].isoformat()
            out.append(d)
        return out

    def exists(self, event_id):
        return self.col.count_documents({"event_id": event_id}, limit=1) == 1

    def clear(self):
        self.col.delete_many({})


class PgStore:
    backend = "postgresql-jsonb"

    def insert_many(self, events):
        if not events:
            return 0, 0
        import psycopg2.extras
        rows = [(e["event_id"], e["client_id"], e["database_id"], e["type"], e["event_time"],
                 e["received_time"], psycopg2.extras.Json(e["details"])) for e in events]
        with db.tx() as cur:
            # RETURNING only yields rows that were really inserted (not the duplicates)
            got = psycopg2.extras.execute_values(
                cur,
                "INSERT INTO telemetry_event (event_id, client_id, database_id, type, event_time,"
                " received_time, details) VALUES %s ON CONFLICT (event_id) DO NOTHING RETURNING 1",
                rows, page_size=2000, fetch=True)
        return len(got), len(rows) - len(got)

    def count(self):
        return db.one("SELECT count(*) AS n FROM telemetry_event")["n"]

    def stats(self):
        late = db.one("SELECT count(*) AS n FROM telemetry_event "
                      "WHERE received_time - event_time > make_interval(secs => %s)",
                      (config.LATE_SECONDS,))["n"]
        by_type = {r["type"]: r["n"] for r in
                   db.all_("SELECT type, count(*) AS n FROM telemetry_event GROUP BY type")}
        return {"backend": self.backend, "total": self.count(), "late": late, "by_type": by_type}

    def recent(self, client_id=None, limit=20):
        rows = db.all_("SELECT event_id::text, client_id, database_id, type, event_time, "
                       "received_time, details FROM telemetry_event "
                       "WHERE (%s::bigint IS NULL OR client_id = %s) "
                       "ORDER BY event_time DESC LIMIT %s", (client_id, client_id, limit))
        for r in rows:
            r["event_time"] = r["event_time"].isoformat()
            r["received_time"] = r["received_time"].isoformat()
        return rows

    def exists(self, event_id):
        return db.one("SELECT count(*) AS n FROM telemetry_event WHERE event_id = %s",
                      (event_id,))["n"] == 1

    def clear(self):
        db.one("WITH d AS (DELETE FROM telemetry_event RETURNING 1) SELECT count(*) FROM d")


_store = None


def get_store():
    global _store
    if _store is None:
        if config.MONGO_URI:
            try:
                _store = MongoStore(config.MONGO_URI, config.MONGO_DB)
            except Exception as e:                      # pymongo missing / server down
                print(f"[telemetry] MongoDB unavailable ({e.__class__.__name__}); "
                      f"using PostgreSQL JSONB fallback")
        if _store is None:
            _store = PgStore()
    return _store
