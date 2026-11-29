# Results

Policy: `tests/policies/all-ap.json`

**Table 1. Requests sent through your service during the partition**

| Operation | Mode | Sent | Answered `200` | Answered `202` | Refused `503` | Other answers | Slowest answer (ms) | Pending, later applied | Broken promises |
|---|---|---|---|---|---|---|---|---|---|
| `view_stock` | `ap` | 5 | 5 | 0 | 0 | 0 | 1443 | n/a | n/a |
| `reserve` | `ap` | 40 | 0 | 40 | 0 | 0 | 1909 | 36 | 4 |
| `release` | `ap` | 3 | 0 | 3 | 0 | 0 | 1612 | 3 | 0 |
| `restock` | `ap` | 3 | 0 | 3 | 0 | 0 | 1830 | 3 | 0 |

**Table 2. Reservations on the majority side**

| Sent | Confirmed | Refused (`409`) | Other |
|---|---|---|---|
| 70 | 70 | 0 | 0 |

**Table 3. Stock views during the partition**

| View | Time (s after `on`) | `available` your service reported | `version` your service reported | `available` on the primary | `version` on the primary |
|---|---|---|---|---|---|
| 1 | 2.5 | 100 | 0 | 95 | 5 |
| 2 | 3.9 | 100 | 0 | 69 | 31 |
| 3 | 4.5 | 100 | 0 | 59 | 41 |
| 4 | 5.5 | 100 | 0 | 41 | 59 |
| 5 | 6.5 | 100 | 0 | 30 | 70 |

**Table 4. Final state, read from the primary after healing**

| Measure | Value |
|---|---|
| `available` | 0 |
| `sold` | 103 |
| `version` | 112 |
| documents in `shop.compensations` | 4 |
| oversold units | 0 |
| time to reconcile (s, from `off` until the outbox is empty) | 3.3 |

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
      "applied": 3,
      "compensated": 0
    },
    "reserve": {
      "applied": 36,
      "compensated": 4
    },
    "restock": {
      "applied": 3,
      "compensated": 0
    }
  },
  "requests": {
    "release/ap": {
      "202": 3
    },
    "reserve/ap": {
      "202": 40
    },
    "restock/ap": {
      "202": 3
    },
    "view_stock/ap": {
      "200": 5
    }
  }
}
```
