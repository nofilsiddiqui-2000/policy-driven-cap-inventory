"""Inventory service for the bike shop (COEN 6313, Assignment 2, Problem 1).

    python inventory_service.py --policy policy-pmix.yaml --outbox outbox.db

Whether each operation is CP or AP during a partition is set by the policy file (R3), not by
the caller. Listens on http://127.0.0.1:5000.

REUSED CODE: adapted from labs/cap-partition/service/capService.py
  - the MongoClient timeout settings (capService.py lines 38-43); here they come from the
    policy file's `detection` block instead of environment variables
  - the majority handle `cp` and the AP handle `ap` (lines 45-50)
  - the atomic, idempotent, conditional write `apply_op` (lines 59-76), generalised to
    `apply_write` for the three write operations of R2
  - the SQLite outbox with INSERT OR IGNORE (lines 54-56, 92-97) and the replay thread
    `flush_outbox` (lines 127-142), extended with compensation records (R6)
New: policy loading and validation, per-operation modes, Retry-After, staleness fields,
compensations, GET /policy, GET /stats, GET /ops.
"""
import argparse, datetime as dt, json, math, sqlite3, sys, threading, time
from collections import defaultdict

import yaml
from flask import Flask, g, jsonify, request
from pymongo import MongoClient, ReadPreference, ReturnDocument, monitoring
from pymongo.errors import ConnectionFailure, DuplicateKeyError, WTimeoutError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

DEFAULT_URI = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
OPERATIONS = ("view_stock", "reserve", "release", "restock")
MODES = ("cp", "ap")
DETECTION_KEYS = ("heartbeat_ms", "server_selection_ms", "socket_timeout_ms")
CLIENT_TIMEOUT_MS = 3000      # the drivers' HTTP timeout (run_experiment.py CLIENT_TIMEOUT)
RETRY_AFTER_S = 5             # what a refused caller is told to wait (Retry-After header)
REPLAY_EVERY_S = 0.2          # how often the replay thread looks at the outbox


# ================================================================ R3: the policy file
class PolicyError(Exception):
    pass


class _StrictLoader(yaml.SafeLoader):
    """YAML loader that refuses duplicate keys (plain YAML silently keeps the last one,
    so `reserve` written twice would hide a mistake). JSON is valid YAML, so this reads both."""


def _no_duplicates(loader, node, deep=False):
    keys = [loader.construct_object(k, deep=deep) for k, _ in node.value]
    dup = {k for k in keys if keys.count(k) > 1}
    if dup:
        raise PolicyError(f"key {sorted(dup)[0]!r} appears more than once (line {node.start_mark.line + 1})")
    return loader.construct_mapping(node, deep)


_StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _no_duplicates)


def load_policy(path):
    """Read and validate the policy. Returns {"detection": {...}, "operations": {op: {"mode": m}}}.
    Raises PolicyError with a message that says exactly what is wrong."""
    try:
        with open(path, encoding="utf-8") as f:
            doc = yaml.load(f, Loader=_StrictLoader)
    except OSError as e:
        raise PolicyError(f"cannot read {path}: {e.strerror}")
    except yaml.YAMLError as e:
        raise PolicyError("not valid YAML/JSON: " + " ".join(str(e).split()))   # one line
    if not isinstance(doc, dict):
        raise PolicyError("the file must be a mapping with keys 'detection' and 'operations'")
    extra = set(doc) - {"detection", "operations"}
    if extra:
        raise PolicyError(f"unknown top-level key(s): {sorted(extra)}")

    det = doc.get("detection")
    if not isinstance(det, dict):
        raise PolicyError("'detection' is missing or not a mapping")
    for k in DETECTION_KEYS:
        v = det.get(k)
        if not isinstance(v, int) or isinstance(v, bool) or v <= 0:
            raise PolicyError(f"detection.{k} must be a positive integer (milliseconds), got {v!r}")
    if set(det) - set(DETECTION_KEYS):
        raise PolicyError(f"unknown key(s) in detection: {sorted(set(det) - set(DETECTION_KEYS))}")
    if det["heartbeat_ms"] < 500:
        raise PolicyError("detection.heartbeat_ms must be at least 500 (the MongoDB driver's minimum)")

    ops = doc.get("operations")
    if not isinstance(ops, dict):
        raise PolicyError("'operations' is missing or not a mapping")
    unknown = set(ops) - set(OPERATIONS)
    if unknown:
        raise PolicyError(f"unknown operation(s): {sorted(unknown)}; allowed: {list(OPERATIONS)}")
    missing = [op for op in OPERATIONS if op not in ops]
    if missing:
        raise PolicyError(f"operation(s) missing: {missing}; every one of {list(OPERATIONS)} needs a mode")
    for op in OPERATIONS:
        entry = ops[op]
        if not isinstance(entry, dict) or set(entry) != {"mode"}:
            raise PolicyError(f"operations.{op} must be exactly {{mode: cp|ap}}, got {entry!r}")
        if entry["mode"] not in MODES:     # exact match: 'AP', 'Ap', ' ap' are all refused
            raise PolicyError(f"operations.{op}.mode must be 'cp' or 'ap', got {entry['mode']!r}")
    return {"detection": {k: det[k] for k in DETECTION_KEYS},
            "operations": {op: {"mode": ops[op]["mode"]} for op in OPERATIONS}}


def now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(msg):
    print(f"{now_iso()} {msg}", flush=True)


# ================================================================ R2: the write operations
# The condition each write needs and the change it makes. reserve is exactly the update of
# majority_driver.py (R7), so both sides of the partition protect the same invariant.
WRITES = {
    "reserve": {"condition": lambda n: {"available": {"$gte": n}},
                "change":    lambda n: {"available": -n, "sold": n},
                "reason":    "available < qty"},
    "release": {"condition": lambda n: {"sold": {"$gte": n}},
                "change":    lambda n: {"available": n, "sold": -n},
                "reason":    "sold < qty"},
    "restock": {"condition": lambda n: {},
                "change":    lambda n: {"available": n},
                "reason":    None},          # no condition: it can never fail on stock
}
STATE = {"available": 1, "sold": 1, "version": 1}


def _state(doc):
    return {"available": doc["available"], "sold": doc["sold"], "version": doc["version"]}


class Primary(monitoring.TopologyListener):
    """Watches the driver's view of the replica set, so that a stale answer can say since
    when the primary has been out of reach, and replay can wait until one is known."""

    def __init__(self):
        self.known, self.lost_at = False, None

    def opened(self, event):
        pass

    def closed(self, event):
        pass

    def description_changed(self, event):
        known = event.new_description.has_writable_server()
        if self.known and not known:
            self.lost_at = now_iso()
            log("driver: primary no longer reachable")
        elif known and not self.known:
            self.lost_at = None
            log("driver: primary reachable")
        self.known = known


# ================================================================ the service
class InventoryService:
    def __init__(self, policy, outbox_path, mongo_uri):
        self.policy = policy
        self.mode = {op: policy["operations"][op]["mode"] for op in OPERATIONS}
        det = policy["detection"]
        self.primary = Primary()
        # R3/R4: the detection block bounds how long any request can wait for the primary:
        # at most server_selection_ms to find it, socket_timeout_ms for its answer, and
        # one automatic retry of a read or write (another server selection).
        self.client = MongoClient(
            mongo_uri,
            heartbeatFrequencyMS=det["heartbeat_ms"],
            serverSelectionTimeoutMS=det["server_selection_ms"],
            connectTimeoutMS=det["server_selection_ms"],
            socketTimeoutMS=det["socket_timeout_ms"],
            event_listeners=[self.primary])
        db = self.client["shop"]
        majority = WriteConcern("majority", wtimeout=det["server_selection_ms"])
        # CP: majority-acknowledged writes, majority-committed reads, primary only (R4).
        self.cp = db.get_collection("items", write_concern=majority,
                                    read_concern=ReadConcern("majority"),
                                    read_preference=ReadPreference.PRIMARY)
        # AP reads when the primary is out of reach: any reachable member, local data (R5).
        self.ap = db.get_collection("items", read_concern=ReadConcern("local"),
                                    read_preference=ReadPreference.PRIMARY_PREFERRED)
        self.compensations = db.get_collection("compensations", write_concern=WriteConcern("majority"))

        # R6: the durable outbox. synchronous=FULL makes SQLite flush to disk on every commit,
        # and we commit before answering 202, so an accepted write survives a crash.
        self.db_lock = threading.Lock()
        self.outbox = sqlite3.connect(outbox_path, check_same_thread=False, isolation_level=None)
        self.outbox.execute("PRAGMA synchronous=FULL")
        self.outbox.execute("CREATE TABLE IF NOT EXISTS outbox (op_id TEXT PRIMARY KEY, "
                            "operation TEXT NOT NULL, item_id TEXT NOT NULL, qty INTEGER NOT NULL, "
                            "accepted_at TEXT NOT NULL)")

        self.stats_lock = threading.Lock()
        self.requests = defaultdict(lambda: defaultdict(int))      # "reserve/ap" -> {"202": n}
        self.replay = {op: {"applied": 0, "compensated": 0} for op in WRITES}

    # ------------------------------------------------------------ writes
    def apply_write(self, op, item_id, qty, op_id):
        """One atomic, conditional, idempotent update on the primary (R2). Returns
        (code, body). Raises ConnectionFailure or WTimeoutError if the primary is out of reach."""
        spec = WRITES[op]
        flt = {"_id": item_id, "ops": {"$ne": op_id}, **spec["condition"](qty)}
        upd = {"$inc": {**spec["change"](qty), "version": 1},
               "$push": {"ops": {"$each": [op_id], "$slice": -1000}}}
        doc = self.cp.find_one_and_update(flt, upd, projection=STATE,
                                          return_document=ReturnDocument.AFTER)
        if doc:
            return 200, {"status": "applied", "op_id": op_id, **_state(doc)}
        cur = self.cp.find_one({"_id": item_id})          # nothing matched: which part failed?
        if cur is None:
            return 404, {"status": "error", "message": f"unknown item {item_id}"}
        if op_id in cur.get("ops", []):
            return 200, {"status": "duplicate", "op_id": op_id, **_state(cur)}
        return 409, {"status": "rejected", "op_id": op_id, "reason": spec["reason"], **_state(cur)}

    def write(self, op, item_id, qty, op_id):
        try:
            return self.apply_write(op, item_id, qty, op_id), {}
        except (ConnectionFailure, WTimeoutError) as e:
            # WTimeoutError: applied on the primary, not yet confirmed by a majority. The
            # outcome is unknown; in ap the outbox replays it, and op_id makes that safe.
            if self.mode[op] == "ap":
                return self.enqueue(op, item_id, qty, op_id), {}
            return self.refuse(f"primary unreachable ({type(e).__name__}); {op} is cp", op_id)

    def enqueue(self, op, item_id, qty, op_id):
        """R5: store the write durably, then answer 202. The same op_id twice is stored once."""
        with self.db_lock:
            self.outbox.execute("INSERT OR IGNORE INTO outbox VALUES (?,?,?,?,?)",
                                (op_id, op, item_id, qty, now_iso()))
            accepted_at = self.outbox.execute("SELECT accepted_at FROM outbox WHERE op_id=?",
                                              (op_id,)).fetchone()
        return 202, {"status": "pending", "op_id": op_id, "operation": op, "qty": qty,
                     "accepted_at": accepted_at[0] if accepted_at else None,
                     "message": "accepted; will be applied when the primary is reachable, "
                                "or cancelled (see shop.compensations) if stock no longer allows it"}

    def refuse(self, message, op_id=None):
        """R4: a clean refusal with Retry-After, never a hang."""
        body = {"status": "unavailable", "message": message, "retry_after_s": RETRY_AFTER_S}
        if op_id:
            body["op_id"] = op_id
        return (503, body), {"Retry-After": str(RETRY_AFTER_S)}

    # ------------------------------------------------------------ reads
    def view_stock(self, item_id):
        # Primary believed reachable (or cp): read it, majority-committed, as CP does (R5).
        if self.mode["view_stock"] == "cp" or self.primary.known:
            try:
                doc = self.cp.find_one({"_id": item_id}, STATE)
                if doc is None:
                    return (404, {"status": "error", "message": f"unknown item {item_id}"}), {}
                return (200, {"status": "ok", "item_id": item_id, **_state(doc),
                              "consistency": "majority-committed", "source": "primary"}), {}
            except ConnectionFailure as e:
                if self.mode["view_stock"] == "cp":
                    return self.refuse(f"primary unreachable ({type(e).__name__}); view_stock is cp")
        # ap, primary out of reach: answer from any reachable member, and say how stale it may be.
        try:
            doc = self.ap.find_one({"_id": item_id}, STATE)
        except ConnectionFailure as e:
            return self.refuse(f"no member reachable ({type(e).__name__})")
        if doc is None:
            return (404, {"status": "error", "message": f"unknown item {item_id}"}), {}
        with self.db_lock:
            pending = self.outbox.execute("SELECT COUNT(*) FROM outbox WHERE item_id=?",
                                          (item_id,)).fetchone()[0]
        return (200, {"status": "ok", "item_id": item_id, **_state(doc),
                      "consistency": "possibly stale",
                      "source": "a reachable member (primary out of reach)",
                      "primary_unreachable_since": self.primary.lost_at,
                      "pending_ops": pending,
                      "note": "version is the number of writes this copy has seen; the primary "
                              "may hold a higher version. pending_ops are writes accepted here "
                              "and not yet included"}), {}

    # ------------------------------------------------------------ R5/R6: replay
    def replay_forever(self):
        while True:
            time.sleep(REPLAY_EVERY_S)
            try:
                self.replay_once()
            except Exception as e:            # never let the thread die
                log(f"replay: unexpected {type(e).__name__}: {e}")

    def replay_once(self):
        if not self.primary.known:
            return                            # still partitioned: do not burn timeouts
        with self.db_lock:
            rows = self.outbox.execute("SELECT op_id, operation, item_id, qty, accepted_at "
                                       "FROM outbox ORDER BY rowid").fetchall()
        for op_id, op, item_id, qty, accepted_at in rows:      # oldest first
            try:
                code, body = self.apply_write(op, item_id, qty, op_id)
                if code == 200:
                    outcome = "applied"       # also 'duplicate': applied by an earlier attempt
                else:
                    self.compensate(op, item_id, qty, op_id, accepted_at, code, body)
                    outcome = "compensated"
            except (ConnectionFailure, WTimeoutError) as e:
                # Not primary yet (e.g. an election right after healing) or unreachable again:
                # NOT a failed condition, so no compensation. Keep the row, try again later.
                log(f"replay: paused ({type(e).__name__}); {len(rows)} row(s) left")
                return
            with self.db_lock:
                self.outbox.execute("DELETE FROM outbox WHERE op_id=?", (op_id,))
            with self.stats_lock:
                self.replay[op][outcome] += 1
            log(f"replay: {op} {item_id} qty={qty} op_id={op_id} -> {outcome}"
                + ("" if outcome == "applied" else f" ({body.get('reason') or body.get('message')})"))

    def compensate(self, op, item_id, qty, op_id, accepted_at, code, body):
        """R6: the condition failed at replay. Record it, with the state read from the
        primary as evidence. _id = op_id, so replaying twice cannot create two apologies."""
        doc = {"_id": op_id, "operation": op, "item_id": item_id, "qty": qty,
               "reason": (f"{body['reason']} at replay" if code == 409 else "unknown item at replay"),
               "state_at_replay": ({k: body[k] for k in ("available", "sold", "version")}
                                   if code == 409 else None),
               "accepted_at": dt.datetime.fromisoformat(accepted_at.replace("Z", "+00:00")),
               "compensated_at": dt.datetime.now(dt.timezone.utc)}
        try:
            self.compensations.insert_one(doc)
        except DuplicateKeyError:
            pass                              # recorded by an earlier attempt (crash before DELETE)

    # ------------------------------------------------------------ outcome of one write
    def op_status(self, op_id):
        """How a client that got 202 finds out later what happened to its write (T4, Q1)."""
        with self.db_lock:
            row = self.outbox.execute("SELECT operation, item_id, qty, accepted_at FROM outbox "
                                      "WHERE op_id=?", (op_id,)).fetchone()
        if row:
            return (200, {"op_id": op_id, "status": "pending", "operation": row[0], "item_id": row[1],
                          "qty": row[2], "accepted_at": row[3]}), {}
        try:
            comp = self.compensations.with_options(read_preference=ReadPreference.PRIMARY,
                                                   read_concern=ReadConcern("majority")).find_one({"_id": op_id})
            if comp:
                return (200, {"op_id": op_id, "status": "cancelled", "operation": comp["operation"],
                              "item_id": comp["item_id"], "qty": comp["qty"], "reason": comp["reason"],
                              "compensated_at": comp["compensated_at"].isoformat()}), {}
            doc = self.cp.find_one({"ops": op_id}, {"_id": 1})
        except ConnectionFailure as e:
            return self.refuse(f"primary unreachable ({type(e).__name__}); outcome not known yet", op_id)
        if doc:
            return (200, {"op_id": op_id, "status": "applied", "item_id": doc["_id"]}), {}
        return (404, {"op_id": op_id, "status": "unknown",
                      "message": "not pending, applied (among an item's last 1,000 writes) or cancelled"}), {}

    # ------------------------------------------------------------ R6: observability
    def count(self, op, code):
        bucket = str(code) if code in (200, 202, 503) else ("4xx" if 400 <= code < 500 else "other")
        with self.stats_lock:
            self.requests[f"{op}/{self.mode[op]}"][bucket] += 1

    def stats(self):
        with self.db_lock:
            pending = self.outbox.execute("SELECT operation, COUNT(*) FROM outbox "
                                          "GROUP BY operation").fetchall()
        with self.stats_lock:
            return {"requests": {k: dict(v) for k, v in sorted(self.requests.items())},
                    "replay": {op: dict(v) for op, v in self.replay.items()},
                    "outbox_pending": sum(n for _, n in pending),
                    "outbox_pending_by_operation": dict(pending),
                    "primary_reachable": self.primary.known,
                    "primary_unreachable_since": self.primary.lost_at}


# ================================================================ HTTP API
def make_app(svc):
    app = Flask(__name__)

    def answer(op, result):
        (code, body), headers = result
        svc.count(op, code)
        return jsonify(body), code, headers

    @app.get("/policy")
    def get_policy():
        return jsonify(svc.policy)

    @app.get("/stats")
    def get_stats():
        return jsonify(svc.stats())

    @app.get("/ops/<op_id>")
    def op_status(op_id):
        (code, body), headers = svc.op_status(op_id)
        return jsonify(body), code, headers

    @app.get("/items/<item_id>")
    def view_stock(item_id):
        return answer("view_stock", svc.view_stock(item_id))

    @app.post("/items/<item_id>/<op>")
    def write(item_id, op):
        if op not in WRITES:
            return jsonify(status="error", message=f"unknown operation {op}"), 404
        body = request.get_json(silent=True) or {}
        qty, op_id = body.get("qty"), body.get("op_id")
        if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0:
            return answer(op, ((400, {"status": "error", "message": "qty must be a positive integer"}), {}))
        if not isinstance(op_id, str) or not op_id:
            return answer(op, ((400, {"status": "error", "message": "op_id must be a non-empty string"}), {}))
        return answer(op, svc.write(op, item_id, qty, op_id))

    return app


def main():
    ap = argparse.ArgumentParser(description="Inventory service whose CP/AP behaviour is set by a policy file")
    ap.add_argument("--policy", required=True, help="policy file (YAML or JSON), see R3")
    ap.add_argument("--outbox", required=True, help="SQLite file for pending ap writes")
    ap.add_argument("--mongo-uri", default=DEFAULT_URI)
    ap.add_argument("--port", type=int, default=5000)
    a = ap.parse_args()
    try:
        policy = load_policy(a.policy)
    except PolicyError as e:
        print(f"inventory_service: invalid policy file {a.policy}: {e}", file=sys.stderr, flush=True)
        sys.exit(2)
    det = policy["detection"]
    bound = det["server_selection_ms"] + det["socket_timeout_ms"]
    if bound >= CLIENT_TIMEOUT_MS:
        log(f"WARNING: server_selection_ms + socket_timeout_ms = {bound} ms is not below the "
            f"client's {CLIENT_TIMEOUT_MS} ms: refusals may arrive as client-side timeouts (R3)")

    svc = InventoryService(policy, a.outbox, a.mongo_uri)
    log(f"policy {a.policy}: {json.dumps(policy)}")
    log(f"outbox {a.outbox}: {svc.stats()['outbox_pending']} pending write(s) from before")
    # Give the driver a moment to find the members (not required: we also start mid-partition).
    deadline = time.time() + math.ceil(2 * det["heartbeat_ms"] / 1000)
    while not svc.primary.known and time.time() < deadline:
        time.sleep(0.1)
    log(f"primary {'reachable' if svc.primary.known else 'NOT reachable'} at start-up")
    threading.Thread(target=svc.replay_forever, daemon=True).start()
    log(f"listening on http://127.0.0.1:{a.port}")
    make_app(svc).run(host="127.0.0.1", port=a.port, threaded=True)


if __name__ == "__main__":
    main()
