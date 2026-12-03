"""Inventory service for the bike shop (COEN 6313, Assignment 2, Problem 1).

    python inventory_service.py --policy policy-pmix.yaml --outbox outbox.db

Whether each operation is CP or AP during a partition is set by the policy file (R3), not by
the caller. Listens on http://127.0.0.1:5000.

REUSED CODE: adapted from labs/cap-partition/service/capService.py
  - the MongoClient timeout settings (lines 38-43); here they come from the policy file
  - the majority handle `cp` and the AP handle `ap` (lines 45-50)
  - the atomic, idempotent, conditional write `apply_op` (lines 59-76), used here as
    `apply_write` for the three write operations of R2
  - the SQLite outbox with INSERT OR IGNORE (lines 54-56, 92-97) and the replay thread
    `flush_outbox` (lines 127-142)
New: the policy file and its checks, one mode per operation, Retry-After, compensation
records, GET /policy and GET /stats.
"""
import argparse, datetime as dt, json, sqlite3, sys, threading, time
from collections import defaultdict

import yaml
from flask import Flask, jsonify, request
from pymongo import MongoClient, ReadPreference, ReturnDocument
from pymongo.errors import ConnectionFailure, DuplicateKeyError, WTimeoutError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

MONGO_URI = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
PORT = 5000
OPERATIONS = ("view_stock", "reserve", "release", "restock")
DETECTION_KEYS = ("heartbeat_ms", "server_selection_ms", "socket_timeout_ms")
RETRY_AFTER_S = 5       # Retry-After header on a 503
REPLAY_EVERY_S = 1      # how often the replay thread tries the outbox (as in the lab)


def now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(msg):
    print(f"{now_iso()} {msg}", flush=True)


# ================================================================ R3: the policy file
def load_policy(path):
    """Read the policy (YAML or JSON). Returns (policy, None) if it is valid, else (None, message)."""
    try:
        with open(path, encoding="utf-8") as f:
            policy = yaml.safe_load(f)          # JSON is also valid YAML
    except (OSError, yaml.YAMLError) as e:
        return None, "cannot read it: " + " ".join(str(e).split())
    if not isinstance(policy, dict):
        return None, "it must contain 'detection' and 'operations'"

    det = policy.get("detection")
    if not isinstance(det, dict):
        return None, "'detection' is missing"
    for k in DETECTION_KEYS:
        if not isinstance(det.get(k), int) or det[k] <= 0:
            return None, f"detection.{k} must be a positive number of milliseconds, got {det.get(k)!r}"

    ops = policy.get("operations")
    if not isinstance(ops, dict):
        return None, "'operations' is missing"
    for op in ops:
        if op not in OPERATIONS:
            return None, f"unknown operation {op!r}; the operations are {list(OPERATIONS)}"
    for op in OPERATIONS:
        if op not in ops:
            return None, f"operation {op!r} is missing"
        mode = ops[op].get("mode") if isinstance(ops[op], dict) else None
        if mode not in ("cp", "ap"):
            return None, f"{op}: mode must be 'cp' or 'ap', got {mode!r}"
    return policy, None


# ================================================================ R2: the write operations
# The condition each write needs and the change it makes. reserve is the same update as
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
                "reason":    None},
}


def state(doc):
    return {"available": doc["available"], "sold": doc["sold"], "version": doc["version"]}


class InventoryService:
    def __init__(self, policy, outbox_path):
        self.policy = policy
        self.mode = {op: policy["operations"][op]["mode"] for op in OPERATIONS}
        det = policy["detection"]
        # R3/R4: these timeouts decide how fast a request notices that the primary is gone.
        client = MongoClient(MONGO_URI,
                             heartbeatFrequencyMS=det["heartbeat_ms"],
                             serverSelectionTimeoutMS=det["server_selection_ms"],
                             connectTimeoutMS=det["server_selection_ms"],
                             socketTimeoutMS=det["socket_timeout_ms"])
        db = client["shop"]
        # CP (R4): majority writes, majority reads, primary only.
        self.cp = db.get_collection("items",
                                    write_concern=WriteConcern("majority", wtimeout=det["server_selection_ms"]),
                                    read_concern=ReadConcern("majority"),
                                    read_preference=ReadPreference.PRIMARY)
        # AP reads (R5): any reachable member, its local data.
        self.ap = db.get_collection("items", read_concern=ReadConcern("local"),
                                    read_preference=ReadPreference.PRIMARY_PREFERRED)
        self.compensations = db.get_collection("compensations", write_concern=WriteConcern("majority"))

        # R5/R6: the outbox. synchronous=FULL writes each row to disk before we answer 202.
        self.lock = threading.Lock()
        self.outbox = sqlite3.connect(outbox_path, check_same_thread=False, isolation_level=None)
        self.outbox.execute("PRAGMA synchronous=FULL")
        self.outbox.execute("CREATE TABLE IF NOT EXISTS outbox (op_id TEXT PRIMARY KEY, operation TEXT, "
                            "item_id TEXT, qty INTEGER, accepted_at TEXT)")

        # R6: counters for GET /stats
        self.requests = defaultdict(lambda: defaultdict(int))     # "reserve/ap" -> {"202": n}
        self.replay = {op: {"applied": 0, "compensated": 0} for op in WRITES}

    # ------------------------------------------------------------ writes
    def apply_write(self, op, item_id, qty, op_id):
        """One atomic, conditional update on the primary (R2). The filter also checks that
        op_id is not in ops, so the same write is never applied twice.
        Raises ConnectionFailure / WTimeoutError if the primary cannot be reached."""
        w = WRITES[op]
        doc = self.cp.find_one_and_update(
            {"_id": item_id, "ops": {"$ne": op_id}, **w["condition"](qty)},
            {"$inc": {**w["change"](qty), "version": 1},
             "$push": {"ops": {"$each": [op_id], "$slice": -1000}}},
            return_document=ReturnDocument.AFTER)
        if doc:
            return 200, {"status": "applied", "op_id": op_id, **state(doc)}
        # Nothing matched. Find out why.
        doc = self.cp.find_one({"_id": item_id})
        if doc is None:
            return 404, {"status": "error", "message": f"unknown item {item_id}"}
        if op_id in doc["ops"]:
            return 200, {"status": "duplicate", "op_id": op_id, **state(doc)}
        return 409, {"status": "rejected", "op_id": op_id, "reason": w["reason"], **state(doc)}

    def write(self, op, item_id, qty, op_id):
        try:
            return self.apply_write(op, item_id, qty, op_id), {}
        except (ConnectionFailure, WTimeoutError):
            if self.mode[op] == "ap":
                return self.enqueue(op, item_id, qty, op_id), {}
            return self.refuse(f"primary unreachable; {op} is cp")

    def enqueue(self, op, item_id, qty, op_id):
        """R5: save the write in the outbox, then answer 202. INSERT OR IGNORE: a retry with
        the same op_id does not add a second row."""
        accepted_at = now_iso()
        with self.lock:
            self.outbox.execute("INSERT OR IGNORE INTO outbox VALUES (?,?,?,?,?)",
                                (op_id, op, item_id, qty, accepted_at))
        return 202, {"status": "pending", "op_id": op_id, "accepted_at": accepted_at}

    def refuse(self, message):
        """R4: 503 with a Retry-After header."""
        return (503, {"status": "unavailable", "message": message}), {"Retry-After": str(RETRY_AFTER_S)}

    # ------------------------------------------------------------ reads
    def view_stock(self, item_id):
        try:
            doc = self.cp.find_one({"_id": item_id})        # majority read from the primary
            if doc is None:
                return (404, {"status": "error", "message": f"unknown item {item_id}"}), {}
            return (200, {"item_id": item_id, **state(doc), "consistency": "up to date"}), {}
        except ConnectionFailure:
            if self.mode["view_stock"] == "cp":
                return self.refuse("primary unreachable; view_stock is cp")
        # ap and the primary is out of reach: answer from any reachable member (R5).
        try:
            doc = self.ap.find_one({"_id": item_id})
        except ConnectionFailure:
            return self.refuse("no member reachable")
        if doc is None:
            return (404, {"status": "error", "message": f"unknown item {item_id}"}), {}
        with self.lock:
            pending = self.outbox.execute("SELECT COUNT(*) FROM outbox WHERE item_id=?", (item_id,)).fetchone()[0]
        return (200, {"item_id": item_id, **state(doc), "consistency": "possibly stale",
                      "pending_ops": pending}), {}

    # ------------------------------------------------------------ R5/R6: replay
    def replay_forever(self):
        while True:
            time.sleep(REPLAY_EVERY_S)
            try:
                self.replay_once()
            except Exception as e:          # keep the thread alive
                log(f"replay: error {type(e).__name__}: {e}")

    def replay_once(self):
        with self.lock:
            rows = self.outbox.execute("SELECT op_id, operation, item_id, qty, accepted_at "
                                       "FROM outbox ORDER BY rowid").fetchall()
        for op_id, op, item_id, qty, accepted_at in rows:          # oldest first
            try:
                code, body = self.apply_write(op, item_id, qty, op_id)
                if code == 200:
                    outcome = "applied"
                else:
                    self.compensate(op, item_id, qty, op_id, accepted_at, code, body)
                    outcome = "compensated"
            except (ConnectionFailure, WTimeoutError):
                return          # primary still out of reach: keep the rows, try again later
            with self.lock:
                self.outbox.execute("DELETE FROM outbox WHERE op_id=?", (op_id,))
                self.replay[op][outcome] += 1
            log(f"replay: {op} {item_id} qty={qty} op_id={op_id} -> {outcome}")

    def compensate(self, op, item_id, qty, op_id, accepted_at, code, body):
        """R6: the write cannot be applied at replay. Record it in shop.compensations.
        _id = op_id, so a second attempt cannot create a second record."""
        record = {"_id": op_id, "operation": op, "item_id": item_id, "qty": qty,
                  "reason": f"{body['reason']} at replay" if code == 409 else "unknown item at replay",
                  "state_at_replay": ({k: body[k] for k in ("available", "sold", "version")}
                                      if code == 409 else None),
                  "accepted_at": dt.datetime.fromisoformat(accepted_at.replace("Z", "+00:00")),
                  "compensated_at": dt.datetime.now(dt.timezone.utc)}
        try:
            self.compensations.insert_one(record)
        except DuplicateKeyError:
            pass                            # already recorded by an earlier attempt

    # ------------------------------------------------------------ R6: GET /stats
    def count(self, op, code):
        bucket = str(code) if code in (200, 202, 503) else "4xx"
        with self.lock:
            self.requests[f"{op}/{self.mode[op]}"][bucket] += 1

    def stats(self):
        with self.lock:
            pending = self.outbox.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            return {"requests": {k: dict(v) for k, v in self.requests.items()},
                    "replay": self.replay,
                    "outbox_pending": pending}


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

    @app.get("/items/<item_id>")
    def view_stock(item_id):
        return answer("view_stock", svc.view_stock(item_id))

    @app.post("/items/<item_id>/<op>")
    def write(item_id, op):
        if op not in WRITES:
            return jsonify(status="error", message=f"unknown operation {op}"), 404
        body = request.get_json(silent=True) or {}
        qty, op_id = body.get("qty"), body.get("op_id")
        if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0 or not isinstance(op_id, str) or not op_id:
            return answer(op, ((400, {"status": "error", "message": "need a positive integer qty and an op_id"}), {}))
        return answer(op, svc.write(op, item_id, qty, op_id))

    return app


def main():
    p = argparse.ArgumentParser(description="Inventory service whose CP/AP behaviour is set by a policy file")
    p.add_argument("--policy", required=True)
    p.add_argument("--outbox", required=True)
    a = p.parse_args()
    policy, error = load_policy(a.policy)
    if error:
        print(f"inventory_service: invalid policy file {a.policy}: {error}", file=sys.stderr)
        sys.exit(2)
    svc = InventoryService(policy, a.outbox)
    log(f"policy {a.policy}: {json.dumps(policy)}")
    threading.Thread(target=svc.replay_forever, daemon=True).start()
    make_app(svc).run(host="127.0.0.1", port=PORT, threaded=True)


if __name__ == "__main__":
    main()
