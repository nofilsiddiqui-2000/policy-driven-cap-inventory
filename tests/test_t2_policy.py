"""T2 checks that need no partition: invalid policies stop the service at start-up with a
clear message; a valid one is served at GET /policy; GET /stats has the R6 shape.

    python tests/test_t2_policy.py          (from the submission folder; replica set running)
"""
import os, subprocess, sys, tempfile, time, uuid
import requests
import yaml
from pymongo import MongoClient

HERE = os.path.dirname(os.path.abspath(__file__))
SVC = os.path.join(HERE, "..", "inventory_service.py")
POL = os.path.join(HERE, "policies")
URL = "http://127.0.0.1:5000"
failed = 0


def check(label, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}  {detail}")


def start(policy):
    outbox = os.path.join(tempfile.mkdtemp(), "outbox.db")
    return subprocess.Popen([sys.executable, SVC, "--policy", policy, "--outbox", outbox],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


# 1. every invalid policy: exit code 2 within a few seconds, one clear line
for name in sorted(f for f in os.listdir(POL) if f.startswith("bad-")):
    p = start(os.path.join(POL, name))
    try:
        out, _ = p.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        out = "(still running after 10 s)"
    msg = out.strip().splitlines()[-1] if out.strip() else ""
    check(f"refuses {name}", p.returncode == 2 and "invalid policy" in msg, f"-> {msg}")

# 2. valid policies: GET /policy returns what the file says; /stats has the R6 names
items = MongoClient("mongodb://10.9.0.2:27017,10.9.0.2:27018,10.9.0.1:27019/?replicaSet=rs0")["shop"]["items"]
items.delete_many({})
items.insert_one({"_id": "bike-007", "name": "Soothe Electric bike", "available": 100, "sold": 0,
                  "version": 0, "ops": []})
for name in ("../../policy-pmix.yaml", "reserve-cp.yaml", "all-ap.json"):
    path = os.path.normpath(os.path.join(POL, name))
    p = start(path)
    try:
        for _ in range(50):
            try:
                served = requests.get(URL + "/policy", timeout=1).json()
                break
            except requests.RequestException:
                time.sleep(0.2)
        else:
            served = None
        want = yaml.safe_load(open(path))
        check(f"GET /policy matches {os.path.basename(path)}", served == want, f"{served}")
        r = requests.post(f"{URL}/items/bike-007/reserve", json={"qty": 1, "op_id": f"t2-{uuid.uuid4().hex[:6]}"}, timeout=5)
        requests.post(f"{URL}/items/bike-007/reserve", json={"qty": 0, "op_id": "x"}, timeout=5)
        st = requests.get(URL + "/stats", timeout=5).json()
        mode = want["operations"]["reserve"]["mode"]
        check(f"  /stats shape and counts ({os.path.basename(path)})",
              isinstance(st.get("outbox_pending"), int) and isinstance(st.get("replay"), dict)
              and st["requests"].get(f"reserve/{mode}") == {str(r.status_code): 1, "4xx": 1},
              f"{st}")
    finally:
        p.terminate()
        p.wait()

print(f"\n{'all passed' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
