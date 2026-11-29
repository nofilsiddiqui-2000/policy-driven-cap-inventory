# Results

Policy: `policy-pmix.yaml`

**Table 1. Requests sent through your service during the partition**

| Operation | Mode | Sent | Answered `200` | Answered `202` | Refused `503` | Other answers | Slowest answer (ms) | Pending, later applied | Broken promises |
|---|---|---|---|---|---|---|---|---|---|
| `view_stock` | `ap` | 5 | 5 | 0 | 0 | 0 | 1412 | n/a | n/a |
| `reserve` | `ap` | 40 | 0 | 40 | 0 | 0 | 1893 | 30 | 10 |
| `release` | `cp` | 3 | 0 | 0 | 3 | 0 | 1238 | n/a | n/a |
| `restock` | `cp` | 3 | 0 | 0 | 3 | 0 | 1235 | n/a | n/a |

**Table 2. Reservations on the majority side**

| Sent | Confirmed | Refused (`409`) | Other |
|---|---|---|---|
| 70 | 70 | 0 | 0 |

**Table 3. Stock views during the partition**

| View | Time (s after `on`) | `available` your service reported | `version` your service reported | `available` on the primary | `version` on the primary |
|---|---|---|---|---|---|
| 1 | 2.5 | 100 | 0 | 95 | 5 |
| 2 | 3.9 | 100 | 0 | 70 | 30 |
| 3 | 4.5 | 100 | 0 | 59 | 41 |
| 4 | 5.5 | 100 | 0 | 41 | 59 |
| 5 | 6.5 | 100 | 0 | 30 | 70 |

**Table 4. Final state, read from the primary after healing**

| Measure | Value |
|---|---|
| `available` | 0 |
| `sold` | 100 |
| `version` | 100 |
| documents in `shop.compensations` | 10 |
| oversold units | 0 |
| time to reconcile (s, from `off` until the outbox is empty) | 2.7 |

Checks:

- every `503` carried `Retry-After`: True
- client-side timeouts (no answer within 3 s): 0

`GET /stats` after the run:

```json
{
  "outbox_pending": 0,
  "outbox_pending_by_operation": {},
  "primary_reachable": true,
  "primary_unreachable_since": null,
  "replay": {
    "release": {
      "applied": 0,
      "compensated": 0
    },
    "reserve": {
      "applied": 30,
      "compensated": 10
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
    "reserve/ap": {
      "202": 40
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
