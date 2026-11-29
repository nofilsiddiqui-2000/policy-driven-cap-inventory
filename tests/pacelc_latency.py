"""T4 question 4 (PACELC): with NO partition, do the operations behave differently?

    python3 tests/pacelc_latency.py [--n 300]          (from the submission folder; replica set up)

1. Through the service: latency of each operation with every operation cp (all-cp.yaml) and
   every operation ap (all-ap.json). Our ap mode behaves as cp while the primary is reachable (R5),
   so the two columns should match: the policy only changes behaviour during a partition.
2. Directly with the driver: what an "else: latency" choice would change, the trade-off ap does
   NOT make in this service: reads from the local member C with read concern local vs majority
   reads from the primary, and w:1 vs w:majority writes, with how often a read just after a write
   missed it (stale).
"""
import argparse, os, statistics, subprocess, sys, tempfile, time, uuid
import requests
from pymongo import MongoClient, ReadPreference, ReturnDocument
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=300)
a = ap.parse_args()
URL, ITEM = "http://127.0.0.1:5000", "bike-007"
RS = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
mc = MongoClient(RS)
items = mc["shop"].get_collection("items", write_concern=WriteConcern("majority"))


def seed():
    items.delete_many({})
    items.insert_one({"_id": ITEM, "name": "Soothe Electric bike", "available": 10**6, "sold": 10**6,
                      "version": 0, "ops": []})


def p(ms):
    ms = sorted(ms)
    return f"{statistics.median(ms):6.2f} / {ms[int(0.95 * len(ms))]:6.2f}"


def timed(f, n):
    out = []
    for _ in range(n):
        t = time.perf_counter()
        f()
        out.append((time.perf_counter() - t) * 1000)
    return out


# ---------------------------------------------------------------- 1. through the service
def op_call(op):
    if op == "view_stock":
        return lambda: requests.get(f"{URL}/items/{ITEM}", timeout=3)
    return lambda: requests.post(f"{URL}/items/{ITEM}/{op}",
                                 json={"qty": 1, "op_id": f"p-{uuid.uuid4().hex}"}, timeout=3)


results = {}
for pol in ("all-cp.yaml", "all-ap.json"):
    seed()
    outbox = os.path.join(tempfile.mkdtemp(), "o.db")
    svc = subprocess.Popen([sys.executable, "inventory_service.py", "--policy",
                            os.path.join(HERE, "policies", pol), "--outbox", outbox],
                           cwd=os.path.join(HERE, ".."), stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            requests.get(URL + "/policy", timeout=1)
            break
        except requests.RequestException:
            time.sleep(0.2)
    for op in ("view_stock", "reserve", "release", "restock"):
        timed(op_call(op), 20)                                     # warm-up
        results[(pol, op)] = timed(op_call(op), a.n)
    svc.terminate()
    svc.wait()

print(f"1. Through the service, no partition, n={a.n} each: median / p95 latency in ms\n")
print(f"   {'operation':12} {'all cp':>17} {'all ap':>17}")
for op in ("view_stock", "reserve", "release", "restock"):
    print(f"   {op:12} {p(results[('all-cp.yaml', op)]):>17} {p(results[('all-ap.json', op)]):>17}")

# ---------------------------------------------------------------- 2. directly with the driver
seed()
db = mc["shop"]
maj_read = db.get_collection("items", read_concern=ReadConcern("majority"), read_preference=ReadPreference.PRIMARY)
local_c = MongoClient("mongodb://10.9.0.1:27019", directConnection=True)["shop"].get_collection(
    "items", read_concern=ReadConcern("local"))
w_maj = db.get_collection("items", write_concern=WriteConcern("majority"))
w_one = db.get_collection("items", write_concern=WriteConcern(1))


def write(coll):
    return coll.find_one_and_update({"_id": ITEM}, {"$inc": {"version": 1}}, projection={"version": 1},
                                    return_document=ReturnDocument.AFTER)["version"]


print(f"\n2. Directly with the driver, no partition, n={a.n} each\n")
print(f"   {'read':46} {'median / p95 ms':>17}")
print(f"   {'majority read from the primary (our cp and ap)':46} {p(timed(lambda: maj_read.find_one({'_id': ITEM}), a.n)):>17}")
print(f"   {'local read from member C (an else-latency ap)':46} {p(timed(lambda: local_c.find_one({'_id': ITEM}), a.n)):>17}")
print(f"\n   {'write, then read C at once':46} {'write median/p95':>17}  stale reads on C")
for label, coll in (("w:majority (what every write here uses)", w_maj), ("w:1", w_one)):
    ms, stale = [], 0
    for _ in range(a.n):
        t = time.perf_counter()
        v = write(coll)
        ms.append((time.perf_counter() - t) * 1000)
        stale += local_c.find_one({"_id": ITEM}, {"version": 1})["version"] < v
    print(f"   {label:46} {p(ms):>17}  {stale:4}/{a.n} ({100 * stale / a.n:4.1f} %)")
seed()
