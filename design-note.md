# Design note: CP or AP for each operation of the inventory service

All numbers come from my marked run in `results/` (policy P-MIX), unless I name another file. I
ran P-MIX three times and got the same counts each time.

## 1. AP vs CP in my run

| | `view_stock` (AP) | `reserve` (AP) | `release` (CP) | `restock` (CP) |
|---|---|---|---|---|
| Answered during the cut | 5 of 5 | 40 of 40 (`202`) | 0 of 3 (`503`) | 0 of 3 (`503`) |
| Broken promises | – | 10 of 40 | 0 | 0 |
| Stale data | showed 100 bikes; the real number went down to 30 | – | – | – |
| Answer time | 1.0 to 1.5 s | about 1.9 s | 1.4 to 1.8 s | about 1.8 s |
| Time to reconcile | – | 1.9 s | – | – |

**What AP gave me.** With `reserve` as AP, all 40 customers got an answer, and 30 of them got a
bike. When I ran the same test with `reserve` as CP (`extra-runs/reserve-cp`), all 40 were
refused and 30 bikes stayed unsold.

**What AP cost me.** 10 customers were told "pending" and were cancelled later. The stock view
showed 100 bikes while the real number went down to 30. It was marked "possibly stale", but it was
still wrong. AP answers were also slow (1 to 2 s), because the service first waits 1 s for the
primary before it gives up.

**What CP gave me.** The 6 CP requests were refused, but no promise was broken. In every run,
0 bikes were oversold.

**Would I keep `reserve` as AP?** The number of cancellations is simple: 40 accepted − 30 bikes
left = 10. So I got 3 extra sales for each cancellation. For an expensive e-bike, I think one
cancellation in four is too many. I would keep `reserve` as AP, but accept only a limited number
of pending reservations during a partition and refuse the rest. I did not build or test this; it
is only an idea.

## 2. Questions

**Q1. What should the client show on `202`, and how does it find out the result?**
It should show "Reservation received, waiting for confirmation", with the `op_id` as a reference.
It should never say "confirmed", and the shop should not charge the card yet. After the network
heals, the service replays the reservation. If it fails, it is written in `shop.compensations`.
So the shop checks the `op_id`: if it is in `shop.compensations`, the reservation was cancelled;
if not, it went through. The shop then tells the customer, for example by email. My crash test
(`tests/test_crash.py`, part C) shows both cases.

**Q2. Can a replayed `restock` or `release` fail?** `restock` has no condition, so it cannot fail
(unless the item does not exist). `release` needs `sold ≥ n`, so it can fail. I tested this in
`tests/test_release_replay.py`: with `sold` = 0, a release got `202` during the partition and was
cancelled at replay. The restock was applied. So `restock` can safely be AP, but `release` cannot.
That is why I kept `release` as CP.

**Q3. The service crashes after 15 `202`s. What must the outbox guarantee?**

1. Each write is saved to disk before the `202` is sent, so a crash cannot lose it.
2. A write is never applied twice: the database update checks that its `op_id` is not already
   applied.
3. A row is deleted from the outbox only after its write is applied or cancelled.
4. A retry with the same `op_id` does not create a second row.

My service does all four. I tested it in `tests/test_crash.py`. After 15 `202`s I killed the
service, and the 15 writes were still on disk. After a restart and healing, all 15 were applied
exactly once (available 85, sold 15). I also tested a crash between "applied" and "deleted":
replay saw the write as a duplicate and did not apply it again.

**Q4. PACELC: is there any difference without a partition?** No. Without a partition, AP works
exactly like CP. I sent 300 requests per operation with an all-CP policy and an all-AP policy
(`tests/pacelc_latency.py`). The median times were almost the same:

| Median (ms) | `view_stock` | `reserve` | `release` | `restock` |
|---|---|---|---|---|
| all CP | 1.83 | 6.49 | 6.92 | 6.80 |
| all AP | 1.80 | 6.43 | 6.63 | 6.82 |

The real difference is between reads (about 1.8 ms) and writes (about 6.5 ms), because every
write waits until a majority of the servers has it. To measure this, I send the same requests
under each policy with no partition and compare the times.
