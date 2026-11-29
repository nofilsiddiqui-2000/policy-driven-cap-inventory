"""T1 checks, with the replica set intact (no partition). The service must be running.

    python tests/test_t1.py

Each line prints PASS or FAIL. Resets bike-007 to the R1 start document first.
"""
import sys, uuid
from concurrent.futures import ThreadPoolExecutor
import requests
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

URL, ITEM = "http://127.0.0.1:5000", "bike-007"
RS = "mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0"
items = MongoClient(RS)["shop"].get_collection("items", write_concern=WriteConcern("majority"))
failed = 0


def seed(available=100, sold=0):
    items.delete_many({})
    items.insert_one({"_id": ITEM, "name": "Soothe Electric bike", "available": available,
                      "sold": sold, "version": 0, "ops": []})


def post(op, qty=1, op_id=None, item=ITEM):
    body = {"qty": qty, "op_id": op_id or f"t1-{op}-{uuid.uuid4().hex[:8]}"}
    r = requests.post(f"{URL}/items/{item}/{op}", json=body, timeout=5)
    return r.status_code, r.json()


def check(label, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}  {detail}")


seed()
r = requests.get(f"{URL}/items/{ITEM}", timeout=5)
b = r.json()
check("view_stock returns available/version", r.status_code == 200 and b["available"] == 100
      and b["version"] == 0, f"{r.status_code} {b}")

c, b = post("reserve", 3)
check("reserve 3: available 97, sold 3, version 1",
      c == 200 and (b["available"], b["sold"], b["version"]) == (97, 3, 1), f"{c} {b}")
c, b = post("release", 2)
check("release 2: available 99, sold 1, version 2",
      c == 200 and (b["available"], b["sold"], b["version"]) == (99, 1, 2), f"{c} {b}")
c, b = post("restock", 5)
check("restock 5: available 104, sold 1, version 3",
      c == 200 and (b["available"], b["sold"], b["version"]) == (104, 1, 3), f"{c} {b}")

c1, b1 = post("reserve", 1, op_id="t1-dup-1")
c2, b2 = post("reserve", 1, op_id="t1-dup-1")
doc = items.find_one({"_id": ITEM})
check("same op_id sent twice is applied once",
      c1 == 200 and c2 == 200 and b2["status"] == "duplicate" and doc["available"] == 103
      and doc["version"] == 4, f"{b1['status']} then {b2['status']}, available {doc['available']}")

c, b = post("reserve", 1000)
check("reserve more than available -> 409", c == 409, f"{c} {b}")
c, b = post("release", 1000)
check("release more than sold -> 409", c == 409, f"{c} {b}")
doc = items.find_one({"_id": ITEM})
check("a 409 changes nothing", doc["version"] == 4, f"version {doc['version']}")

r = requests.get(f"{URL}/items/bike-999", timeout=5)
check("view_stock unknown item -> 404", r.status_code == 404, f"{r.status_code}")
c, b = post("reserve", 1, item="bike-999")
check("reserve unknown item -> 404", c == 404, f"{c} {b}")

for bad in ({"qty": 0, "op_id": "x"}, {"qty": "2", "op_id": "x"}, {"qty": 1}):
    r = requests.post(f"{URL}/items/{ITEM}/reserve", json=bad, timeout=5)
    check(f"bad body {bad} -> 400", r.status_code == 400, f"{r.status_code}")

# Invariant under concurrency: 120 customers race for 100 bikes.
seed()
with ThreadPoolExecutor(max_workers=40) as pool:
    codes = list(pool.map(lambda _: post("reserve", 1)[0], range(120)))
doc = items.find_one({"_id": ITEM})
check("120 concurrent reserves on 100 bikes: 100 x 200, 20 x 409, available 0",
      codes.count(200) == 100 and codes.count(409) == 20 and doc["available"] == 0
      and doc["sold"] == 100 and doc["version"] == 100,
      f"200={codes.count(200)} 409={codes.count(409)} available={doc['available']} "
      f"sold={doc['sold']} version={doc['version']}")

seed()   # leave the start document behind
print(f"\n{'all passed' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
