# Design note: per-operation CP/AP for the inventory service

All numbers are from my marked run in `results/` (policy P-MIX), unless I name another file. I
kept five P-MIX runs and they all gave the same counts; only the timings changed.

## 1. What `ap` gave me, and what it cost

| | `view_stock` (ap) | `reserve` (ap) | `release` (cp) | `restock` (cp) |
|---|---|---|---|---|
| Answered during the cut | 5 of 5 | 40 of 40 (`202`) | 0 of 3 (`503`) | 0 of 3 (`503`) |
| Broken promises | – | 10 of 40 (25 %) | 0 | 0 |
| Stale data | showed 100 the whole time, while the primary went down to 30 | – | – | – |
| Answer time | median 5 ms, slowest 1.4 s | 1.3 to 1.9 s | 1.24 s | 1.23 s |
| Time to reconcile | – | 2.7 s | – | – |

With `reserve` as `ap`, every customer on the minority side got an answer, and 30 of the 40
reservations became real sales. When I ran the same test with `reserve` as `cp`
(`extra-runs/reserve-cp`), all 40 were refused and 30 bikes stayed unsold.

The cost was 10 customers who were told "pending" and then cancelled. The stock view was also
wrong: it showed 100 bikes while the real number went down to 30. It was labelled "possibly
stale", but the number was still wrong. The `202` answers were also slow (at least 1.3 s),
because the service first waits 1 s to find the primary before it saves the write.

The `cp` operations refused 6 requests, but made no promises, so there was nothing to fix later.
In every run, 0 bikes were oversold, because replay uses the same check (`available ≥ n`) as
the majority side.

**Would I keep `reserve` as `ap`?** The 10 cancellations are simply the number of reservations
above the bikes that were left: 40 accepted − (100 − 70 sold on the majority side) = 10. The same
calculation gives the 4 cancellations of my all-`ap` run (`extra-runs/all-ap`), where releases
and restocks added 6 bikes. So in this run I got 3 extra sales for every cancellation. For an
expensive e-bike, I think a one-in-four chance of a cancellation hurts trust more than a clear
"try again later". So I would keep `reserve` as `ap`, but with a limit: during a partition, accept
at most *q* pending reservations per item and refuse the rest with `503`, like the lab's
`AP_WITHDRAW_LIMIT`. With *q* = 30 or less, this run would have had no cancellations. I did not
build or test this limit; it is only a proposal.

## 2. Questions

**Q1. What should the client show on `202`, and how does it find out the result?**
It should show "Reservation received, waiting for confirmation" with the `op_id` as a reference,
and never "confirmed". The shop should not charge the card or ship anything yet. To find out the
result, I added `GET /ops/<op_id>`, which answers `pending`, `applied` or `cancelled` (with the
reason). The client can check this from time to time, and if it retries, it must use the same
`op_id` so the write is not applied twice. If the answer is `cancelled`, the shop apologises and
offers something else, like a back-order. My crash test (`tests/test_crash.py`) checks all three
answers.

**Q2. Can a replayed `restock` or `release` fail?** `restock` has no condition, so it only fails if
the item does not exist. `release` needs `sold ≥ n`, so it can fail. I tested both in
`tests/test_release_replay.py`: with `sold` = 0, a release during the partition got `202`, and
after healing it was cancelled ("sold < qty at replay"); the restock was applied. In the all-`ap`
run all 3 releases worked, but only because the majority side kept selling, so `sold` was high.
Another problem is that `sold` is a total for the whole shop, not for one customer, so a release
for a reservation that was never confirmed could still pass (I did not test this case).

The replay order also matters. Replay goes oldest first. In an earlier all-`ap` practice run, the
log shows 5 reservations cancelled *before* the later releases and restocks gave 6 bikes back, so
1 bike was left unsold (35 applied, 5 cancelled). My conclusion: `restock` is safe as `ap`, but
`release` is not, unless it is checked against that customer's own reservation. That is why I
kept `release` as `cp`.

**Q3. The service crashes after 15 `202`s. What must the outbox guarantee?** Four things, and my
service does all four. (1) The write is saved to disk (SQLite, `synchronous=FULL`) before the
`202` is sent. (2) A write is applied at most once: the update also checks that the `op_id` is
not already in the item's list, so if the crash happens after the update but before the outbox
row is deleted, the next try is a duplicate, not a second sale. (3) A row is deleted only after
it is applied or cancelled. (4) A client retry with the same `op_id` does not add a new row
(`INSERT OR IGNORE`).

I tested this in `tests/test_crash.py`. After 15 `202`s I killed the service, and the 15 rows
were still on disk. I restarted it and retried 3 of them: still 15 rows. After healing, the
outbox was empty in 1.2 s and the primary showed 15 sold, with each `op_id` exactly once. In a
second part, I applied one write by hand and left its row; after restart, replay saw it as a
duplicate. Limits: duplicates are only detected for the last 1,000 writes of an item, and if the
disk itself is lost, the pending writes are lost.

**Q4. Is there any difference without a partition?** In my service, no. `ap` behaves exactly like
`cp` while the primary is reachable. I measured 300 requests per operation with all-`cp` and
all-`ap` policies (`tests/pacelc_latency.py`):

| Median (ms) | `view_stock` | `reserve` | `release` | `restock` |
|---|---|---|---|---|
| all `cp` | 1.44 | 5.76 | 6.00 | 6.36 |
| all `ap` | 1.50 | 5.88 | 5.68 | 6.52 |

The differences are under 0.35 ms and go both ways. The real difference is between reads
(about 1.5 ms) and writes (about 6 ms), because every write waits for a majority. There would
only be a difference if `ap` also chose speed over freshness when there is no partition. I tested
that directly: a `w:1` write took 0.47 ms instead of 3.43 ms, but in 300 of 300 tries a read on C
right after it did not see the write. A local read on C was as fast as a majority read (0.27 vs
0.28 ms), but only because all three servers run on my one machine. To measure this properly,
send the same requests under each policy with no partition and compare the latency and how often
reads miss a recent write.
