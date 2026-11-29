"""T4 question 3: the service crashes during the partition after answering 202 to 15
reservations, and restarts. Are the 15 neither lost nor applied twice?

    sudo $(which python3) tests/test_crash.py [--lab ../cap-partition]     (from the submission folder)

Part A, crash while partitioned:
  seed bike-007 -> start service (P-MIX) -> partition on -> 15 reserves (expect 202)
  -> kill -9 the service (a crash: no clean shutdown) -> count outbox rows on disk
  -> restart with the same outbox, still partitioned -> resend 3 of the 15 op_ids (client retries)
  -> heal -> wait until the outbox is empty -> check the primary.
Part B, crash between "applied on the primary" and "row deleted from the outbox":
  with the service stopped, apply one queued op_id to the primary by hand (what replay does
  just before the crash), leaving its row -> start the service -> replay must see it as a
  duplicate, not apply it again.
"""
import argparse, json, os, signal, sqlite3, subprocess, sys, tempfile, time, uuid
import requests
from pymongo import MongoClient, ReturnDocument
from pymongo.write_concern import WriteConcern

HERE = os.path.dirname(os.path.abspath(__file__))
SVC_DIR = os.path.join(HERE, "..")
ap = argparse.ArgumentParser()
ap.add_argument("--lab", default=os.path.join(SVC_DIR, "..", "cap-partition"))
a = ap.parse_args()
URL, ITEM = "http://127.0.0.1:5000", "bike-007"
RS = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
work = tempfile.mkdtemp(prefix="crash-")
OUTBOX, LOG = os.path.join(work, "outbox.db"), open(os.path.join(work, "service.log"), "a")
T0 = time.time()
failed = 0


def say(msg):
    print(f"[{time.time() - T0:5.1f}s] {msg}", flush=True)


def check(label, ok, detail=""):
    global failed
    failed += not ok
    say(f"{'PASS' if ok else 'FAIL'}  {label}  {detail}")


def partition(state):
    subprocess.run(["bash", os.path.join(a.lab, "setup", "partition.sh"), state], check=True,
                   capture_output=True)
    say(f"partition {state}")


def start_service():
    p = subprocess.Popen([sys.executable, "-u", "inventory_service.py", "--policy", "policy-pmix.yaml",
                          "--outbox", OUTBOX], cwd=SVC_DIR, stdout=LOG, stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            requests.get(URL + "/policy", timeout=1)
            say(f"service started (pid {p.pid})")
            return p
        except requests.RequestException:
            time.sleep(0.2)
    sys.exit("service did not start; see " + LOG.name)


def outbox_rows():
    c = sqlite3.connect(OUTBOX)
    rows = [r[0] for r in c.execute("SELECT op_id FROM outbox ORDER BY rowid")]
    c.close()
    return rows


def reserve(op_id):
    r = requests.post(f"{URL}/items/{ITEM}/reserve", json={"qty": 1, "op_id": op_id}, timeout=3)
    return r.status_code


def wait_drained(limit=60):
    t = time.time()
    while time.time() - t < limit:
        try:
            if requests.get(URL + "/stats", timeout=3).json()["outbox_pending"] == 0:
                return time.time() - t
        except requests.RequestException:
            pass
        time.sleep(0.2)
    return None


db = MongoClient(RS)["shop"]
subprocess.run(["bash", os.path.join(a.lab, "setup", "partition.sh"), "off"], capture_output=True)
db.compensations.drop()
db.items.drop()
db.get_collection("items", write_concern=WriteConcern(w=3, wtimeout=10000)).insert_one(
    {"_id": ITEM, "name": "Soothe Electric bike", "available": 100, "sold": 0, "version": 0, "ops": []})
say(f"seeded {ITEM} (available 100); outbox {OUTBOX}")

# ------------------------------------------------------------------ part A
say("--- part A: crash while partitioned")
svc = start_service()
partition("on")
time.sleep(2)
ids = [f"crash-{i:02d}-{uuid.uuid4().hex[:6]}" for i in range(15)]
codes = [reserve(i) for i in ids]
check("15 reserves during the partition answered 202", codes == [202] * 15, f"{codes}")
st = requests.get(f"{URL}/ops/{ids[0]}", timeout=3).json()["status"]
check("GET /ops/<op_id> during the partition says pending", st == "pending", st)
svc.send_signal(signal.SIGKILL)
svc.wait()
say(f"service killed with SIGKILL (exit {svc.returncode})")
rows = outbox_rows()
check("after the crash the outbox on disk holds the 15 op_ids", sorted(rows) == sorted(ids),
      f"{len(rows)} rows")

svc = start_service()
retry = [reserve(i) for i in ids[:3]]
rows = outbox_rows()
check("restarted, still partitioned: 3 client retries with the same op_ids answered 202, "
      "outbox still 15 rows", retry == [202] * 3 and len(rows) == 15, f"{retry}, {len(rows)} rows")
partition("off")
drained = wait_drained()
check("after healing the outbox drains", drained is not None, f"{drained:.1f} s" if drained else "")
doc = db.items.find_one({"_id": ITEM})
once = all(doc["ops"].count(i) == 1 for i in ids)
check("primary: available 85, sold 15, version 15, each op_id in ops exactly once, 0 compensations",
      (doc["available"], doc["sold"], doc["version"]) == (85, 15, 15) and once
      and db.compensations.count_documents({}) == 0,
      f"available={doc['available']} sold={doc['sold']} version={doc['version']} "
      f"each once={once} compensations={db.compensations.count_documents({})}")
st = requests.get(URL + "/stats", timeout=3).json()
say(f"/stats of the restarted service: replay={json.dumps(st['replay']['reserve'])}")
looked = [requests.get(f"{URL}/ops/{i}", timeout=3).json()["status"] for i in ids]
check("GET /ops/<op_id> reports each of the 15 as applied", looked == ["applied"] * 15, f"{set(looked)}")
svc.terminate()
svc.wait()

# ------------------------------------------------------------------ part B
say("--- part B: crash after the write reached the primary, before its outbox row was deleted")
svc = start_service()
partition("on")
time.sleep(2)
b_id = f"crash-B-{uuid.uuid4().hex[:6]}"
check("1 reserve during the partition answered 202", reserve(b_id) == 202)
svc.send_signal(signal.SIGKILL)
svc.wait()
partition("off")
time.sleep(3)
# What replay does just before the crash: the update reaches the primary ...
db.get_collection("items", write_concern=WriteConcern("majority")).find_one_and_update(
    {"_id": ITEM, "ops": {"$ne": b_id}, "available": {"$gte": 1}},
    {"$inc": {"available": -1, "sold": 1, "version": 1},
     "$push": {"ops": {"$each": [b_id], "$slice": -1000}}}, return_document=ReturnDocument.AFTER)
say(f"applied {b_id} on the primary by hand; its outbox row is still there: {b_id in outbox_rows()}")
# ... and the process dies before DELETE. Restart: replay finds the row again.
svc = start_service()
drained = wait_drained()
doc = db.items.find_one({"_id": ITEM})
check("replay treats it as a duplicate: available 84, sold 16, version 16, op_id once",
      (doc["available"], doc["sold"], doc["version"]) == (84, 16, 16) and doc["ops"].count(b_id) == 1,
      f"available={doc['available']} sold={doc['sold']} version={doc['version']} "
      f"count={doc['ops'].count(b_id)}")
svc.terminate()
svc.wait()

# ------------------------------------------------------------------ part C
say("--- part C: GET /ops/<op_id> for a write that is applied and one that is compensated")
db.compensations.drop()
items_w = db.get_collection("items", write_concern=WriteConcern(w=3, wtimeout=10000))
items_w.update_one({"_id": ITEM}, {"$set": {"available": 1}})
svc = start_service()
partition("on")
time.sleep(2)
c_ids = [f"crash-C{i}-{uuid.uuid4().hex[:6]}" for i in range(2)]
check("2 reserves on 1 unit during the partition answered 202", [reserve(i) for i in c_ids] == [202, 202])
partition("off")
wait_drained()
looked = [requests.get(f"{URL}/ops/{i}", timeout=3).json() for i in c_ids]
check("first is applied, second is cancelled with its reason",
      [x["status"] for x in looked] == ["applied", "cancelled"], f"{looked[1].get('reason')}")
svc.terminate()
svc.wait()
LOG.close()
say(f"service log: {LOG.name}")
print("\n" + ("all passed" if not failed else f"{failed} FAILED"))
sys.exit(1 if failed else 0)
