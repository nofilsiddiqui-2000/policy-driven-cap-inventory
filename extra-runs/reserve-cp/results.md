# Results

Policy: `tests/policies/reserve-cp.yaml`

**Table 1. Requests sent through your service during the partition**

| Operation | Mode | Sent | Answered `200` | Answered `202` | Refused `503` | Other answers | Slowest answer (ms) | Pending, later applied | Broken promises |
|---|---|---|---|---|---|---|---|---|---|
| `view_stock` | `ap` | 5 | 5 | 0 | 0 | 0 | 1266 | n/a | n/a |
| `reserve` | `cp` | 40 | 0 | 0 | 40 | 0 | 1287 | n/a | n/a |
| `release` | `cp` | 3 | 0 | 0 | 3 | 0 | 1242 | n/a | n/a |
| `restock` | `cp` | 3 | 0 | 0 | 3 | 0 | 1240 | n/a | n/a |

**Table 2. Reservations on the majority side**

| Sent | Confirmed | Refused (`409`) | Other |
|---|---|---|---|
| 70 | 70 | 0 | 0 |

**Table 3. Stock views during the partition**

| View | Time (s after `on`) | `available` your service reported | `version` your service reported | `available` on the primary | `version` on the primary |
|---|---|---|---|---|---|
| 1 | 2.5 | 100 | 0 | 95 | 5 |
| 2 | 3.8 | 100 | 0 | 72 | 28 |
| 3 | 4.5 | 100 | 0 | 59 | 41 |
| 4 | 5.5 | 100 | 0 | 41 | 59 |
| 5 | 6.5 | 100 | 0 | 30 | 70 |

**Table 4. Final state, read from the primary after healing**

| Measure | Value |
|---|---|
| `available` | 30 |
| `sold` | 70 |
| `version` | 70 |
| documents in `shop.compensations` | 0 |
| oversold units | 0 |
| time to reconcile (s, from `off` until the outbox is empty) | 0.0 |

Checks:

- every `503` carried `Retry-After`: True
- client-side timeouts (no answer within 3 s): 0

`GET /stats` after the run:

```json
{
  "outbox_pending": 0,
  "outbox_pending_by_operation": {},
  "primary_reachable": false,
  "primary_unreachable_since": "2026-11-29T05:20:45.855Z",
  "replay": {
    "release": {
      "applied": 0,
      "compensated": 0
    },
    "reserve": {
      "applied": 0,
      "compensated": 0
    },
    "restock": {
      "applied": 0,
      "compensated": 0
    }
  },
  "requests": {
    "release/cp": {
      "503": 3
    },
    "reserve/cp": {
      "503": 40
    },
    "restock/cp": {
      "503": 3
    },
    "view_stock/ap": {
      "200": 5
    }
  }
}
```
