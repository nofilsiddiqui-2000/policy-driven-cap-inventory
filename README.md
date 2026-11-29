# Assignment 2, Problem 1 – an inventory service whose CP/AP behaviour is configured, not coded

An inventory service for the bike shop. Whether each operation is CP or AP during a network
partition is set by a policy file that the service owner writes (R3), not by the caller.

| File | Deliverable | Contents |
|---|---|---|
| `inventory_service.py` | D1 | the service (Flask + PyMongo + SQLite outbox) |
| `policy-pmix.yaml` | D2 | the P-MIX policy, exactly as run |
| `results/` | D3 | output of the marked run, unedited: `results.md`, `raw.json`, `service.log` (plus `majority.json` and `outbox.db`, also written by the driver) |
| `design-note.pdf` | D4 | the design note (T4), 2 pages; `design-note.md` is the same text |
| `extra-runs/` | – | two more runs of the same driver cited in the design note: `reserve-cp` (P-MIX with `reserve: cp`) and `all-ap` (every operation `ap`) |
| `tests/` | – | the checks used during development and for the design note (below), with saved outputs |

## Environment

Ubuntu 24.04 under WSL2 (kernel 5.15.167.4-microsoft-standard-WSL2), MongoDB 8.0.38
(`mongodb-org-server` from MongoDB's apt repository), Python 3.12.3, PyMongo 4.19.0,
Flask 3.1.3, requests, PyYAML. Set up as in `labs/cap-partition/TUTORIAL.md` section 3.1; the
only extra package is PyYAML, for the policy file:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r <lab>/requirements.txt pyyaml
sudo MONGOD=$(which mongod) PYTHON=$(which python3) bash <lab>/setup/rs_up.sh
```

## The marked run (reproduce it with this)

From this folder, with the replica set up and the virtual environment active
(`<lab>` is the path to `labs/cap-partition`, which contains `assignment/run_experiment.py`):

```bash
sudo $(which python3) <lab>/assignment/run_experiment.py --policy policy-pmix.yaml \
  --service-cmd "{python} inventory_service.py --policy '{policy}' --outbox '{outbox}'"
```

In my folder layout `<lab>` is `../cap-partition`.

**Why `--service-cmd`.** It is the default command with the two path placeholders in quotes.
`run_experiment.py` fills absolute paths into the command and splits it with `shlex.split`, so a
folder path that contains spaces (mine does: `.../Fall 2026/COEN 6313 POC/...`) breaks into
pieces and the service exits with "unrecognized arguments". The quotes keep each path whole; in
a folder without spaces the default command works too. The service itself starts as R3 says:
`inventory_service.py --policy <file> --outbox <file>`, listening on `http://127.0.0.1:5000`.

I ran the command as WSL's root user (`wsl -d Ubuntu -u root`) rather than through `sudo`; it
is the same command with the same effect. `partition.sh`, `majority_driver.py` and
`run_experiment.py` were used unchanged (R7). I kept five P-MIX runs (`results/` and four
practice runs, not submitted). The counts in Tables 1, 2 and 4 were the same every time; only
the timings and the primary's values in Table 3 changed. `results/` was made with the code as
submitted.

The extra runs use the same command with another `--policy` and `--out`, for example
`--policy tests/policies/all-ap.json --out extra-runs/all-ap`.

## Changing the behaviour

Edit the policy file and restart the service; no code changes. Each of the four operations of R2
must appear exactly once with `mode: cp` or `mode: ap`, and `detection` must give the three
timeouts in milliseconds. Otherwise the service prints one line saying what is wrong and exits
with code 2 before it listens. Exactly `cp` or `ap` is accepted (`AP` is refused), and a key
written twice is refused (plain YAML would silently keep the last one). JSON works too.

## How it works

| Requirement | Where | What it does |
|---|---|---|
| R2 writes | `WRITES`, `apply_write` | one atomic `find_one_and_update` per write: filter = item + `op_id` not in `ops` + condition; update = fields, `version +1`, push `op_id` (last 1,000). `reserve` is exactly the update of `majority_driver.py`. Nothing matched: 404 (no item), 200 `duplicate` (`op_id` already applied), or 409 (condition) |
| R3 policy | `load_policy` | strict validation; `detection` sets `heartbeatFrequencyMS`, `serverSelectionTimeoutMS` (also connect timeout and `wtimeout`) and `socketTimeoutMS`; warns if `server_selection_ms + socket_timeout_ms` is not below the client's 3 s |
| R4 CP | `write`, `refuse` | majority writes and majority reads from the primary; if the primary is out of reach: `503` with `Retry-After: 5` |
| R5 AP reads | `view_stock` | primary believed reachable: majority read from the primary (as CP). Otherwise read concern `local` from any reachable member, labelled `consistency: "possibly stale"`, with `version`, `primary_unreachable_since` and `pending_ops` |
| R5 AP writes | `enqueue` | `INSERT OR IGNORE` into the SQLite outbox (`synchronous=FULL`, committed **before** the `202` is sent), answer `202` with the `op_id` |
| R5/R6 replay | `replay_once` | every 0.2 s while a primary is known, oldest row first, through `apply_write`: applied/duplicate → delete row; 409/404 → write `shop.compensations` (`_id = op_id`, majority write concern), delete row; "not primary"/timeout → stop and retry later, **no** compensation |
| R6 stats | `stats` | `requests` per `operation/mode` and outcome (`200`, `202`, `503`, `4xx`), `replay` per operation (`applied`, `compensated`), `outbox_pending`, plus extra fields |
| T4 Q1 | `op_status` | extra endpoint `GET /ops/<op_id>`: `pending` (in the outbox), `applied`, or `cancelled` (with the reason from `shop.compensations`), so a client that got `202` can learn the outcome |

## Tests

With the replica set up (no partition needed):

```bash
python3 tests/test_t2_policy.py        # 8 invalid policies refused; /policy and /stats for 3 valid ones
python3 inventory_service.py --policy policy-pmix.yaml --outbox /tmp/outbox.db &
python3 tests/test_t1.py               # R1/R2: each operation, duplicate op_id, 409, 404, 400, 120 concurrent reserves on 100
```

For the design note (T4):

```bash
sudo $(which python3) tests/test_crash.py           # Q1, Q3: crash after 15 x 202 and restart; output in tests/crash-test-output.txt
sudo $(which python3) tests/test_release_replay.py  # Q2: replayed release (sold = 0) is cancelled, restock applied; output in tests/release-replay-output.txt
python3 tests/pacelc_latency.py                     # Q4: no-partition latency, all-cp vs all-ap; output in tests/pacelc-output.txt
```

`tests/policies/reserve-cp.yaml` is P-MIX with `reserve: cp`; running the experiment with it
gives 40 × `503` for `reserve` and no broken promises (`extra-runs/reserve-cp`), which shows the
mode switches by configuration only (T2).

## Reused code

`inventory_service.py` adapts parts of `labs/cap-partition/service/capService.py`: the driver
timeouts, the `cp`/`ap` collection handles, `apply_op` (generalised to `apply_write`), the SQLite
outbox with `INSERT OR IGNORE`, and the replay thread `flush_outbox`. This is marked at the top
of the file. The policy layer, CP refusals with `Retry-After`, staleness fields, compensation
records, `/policy`, `/stats` and `/ops` are new.

## Use of AI tools

I used Claude Code (Anthropic) to help me understand the requirements and the lab, to write and
test the code, and to draft the design note. I followed each step, reviewed the results, and
checked the numbers in the note against my own runs.
