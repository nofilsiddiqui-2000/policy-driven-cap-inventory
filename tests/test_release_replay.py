"""T4 question 2: can a replayed restock or release fail?

    sudo $(which python3) tests/test_release_replay.py [--lab ../cap-partition]   (from the submission folder)

Policy all-ap. Seed bike-007 with available 100, sold 0 (nothing reserved yet).
Partition on -> release 1 and restock 1 (both answered 202) -> heal -> wait for replay.
release needs sold >= 1 on the primary; sold is 0, so it must be cancelled.
restock has no condition, so it must be applied.
"""
import argparse, os, subprocess, sys, tempfile, time, uuid
import requests
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

HERE = os.path.dirname(os.path.abspath(__file__))
SVC_DIR = os.path.join(HERE, "..")
ap = argparse.ArgumentParser()
ap.add_argument("--lab", default=os.path.join(SVC_DIR, "..", "cap-partition"))
a = ap.parse_args()
URL, ITEM = "http://127.0.0.1:5000", "bike-007"
RS = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
work = tempfile.mkdtemp(prefix="release-")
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


def post(op, op_id):
    return requests.post(f"{URL}/items/{ITEM}/{op}", json={"qty": 1, "op_id": op_id}, timeout=3).status_code


db = MongoClient(RS)["shop"]
subprocess.run(["bash", os.path.join(a.lab, "setup", "partition.sh"), "off"], capture_output=True)
db.compensations.drop()
db.items.drop()
db.get_collection("items", write_concern=WriteConcern(w=3, wtimeout=10000)).insert_one(
    {"_id": ITEM, "name": "Soothe Electric bike", "available": 100, "sold": 0, "version": 0, "ops": []})
say(f"seeded {ITEM}: available 100, sold 0")

svc = subprocess.Popen([sys.executable, "-u", "inventory_service.py", "--policy",
                        "tests/policies/all-ap.json", "--outbox", OUTBOX],
                       cwd=SVC_DIR, stdout=LOG, stderr=subprocess.STDOUT)
for _ in range(100):
    try:
        requests.get(URL + "/policy", timeout=1)
        break
    except requests.RequestException:
        time.sleep(0.2)
say("service started with tests/policies/all-ap.json")

partition("on")
time.sleep(2)
rel, rst = f"rel-{uuid.uuid4().hex[:6]}", f"rst-{uuid.uuid4().hex[:6]}"
codes = [post("release", rel), post("restock", rst)]
check("release and restock during the partition answered 202", codes == [202, 202], f"{codes}")
partition("off")
for _ in range(150):
    if requests.get(URL + "/stats", timeout=3).json()["outbox_pending"] == 0:
        break
    time.sleep(0.2)
comp = db.compensations.find_one({"_id": rel})
doc = db.items.find_one({"_id": ITEM})
check("replayed release is compensated", comp is not None and rel not in doc["ops"],
      f"reason: {comp['reason'] if comp else 'no record'}")
check("replayed restock is applied", rst in doc["ops"] and db.compensations.find_one({"_id": rst}) is None)
say(f"primary after replay: available={doc['available']} sold={doc['sold']} version={doc['version']}")
svc.terminate()
svc.wait()
LOG.close()
print("\n" + ("all passed" if not failed else f"{failed} FAILED"))
sys.exit(1 if failed else 0)
