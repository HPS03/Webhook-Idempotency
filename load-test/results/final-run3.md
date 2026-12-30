# Load test report: run `run3`

| Traffic | |
|---|---|
| Webhooks sent | 50000 (35008 unique + 14992 duplicates) |
| Throughput | 2857 req/s |
| HTTP errors | 0 % |
| Ingestion latency p50 / p95 / **p99** / max | 12.4 / 41.1 / **65.3** / 307.8 ms |
| Processor drain time after the last request | 37s |

| Correctness check | Expected | Actual | |
|---|---|---|---|
| Orders created | 35008 | 35008 | PASS |
| Events recorded in processed_events | 35008 | 35008 | PASS |
| **Orders processed more than once** (version > 1) | 0 | **0** | PASS |
| Orders not in PAID | 0 | 0 | PASS |
| Outbox events (one per transition) | 35008 | 35008 | PASS |
| Outbox events published to order-events | 35008 | 35008 | PASS |
| Dead letters | 0 | 0 | PASS |
| Duplicates blocked by Redis (Layer 1) + DB (Layer 3) | 14992 | 14992 (14992 + 0) | PASS |
