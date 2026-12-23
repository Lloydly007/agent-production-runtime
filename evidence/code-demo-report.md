# APR runtime report

- Generated: 2026-12-23T10:22:57.651+00:00
- Application: code-repo-ops-demo
- Runtime directory: D:\APR\runs\code-demo
- Config hash: c2e58133bda1b72bda4f96ceecd66f5929de48a3ff2984bf808c6c498fea8a72
- Paused: False

## Tasks and effective outputs

- Tasks: 7 | by status: {'succeeded': 7}
- Attempts: 7 | tasks with retries: 0 | retry rate: 0.0
- Rework tasks: 0/0 succeeded | rework rate: 0.0
- Failures by error class: {}
- Effective outputs (submissions): 1 | artifact versions: 6
- Reviews: 2 | by gate/verdict: {'tests_passed': {'pass': 1}, 'independent_review': {'pass': 1}}

## Timings (milliseconds)

| Metric | n | avg | p50 | p95 | max |
|---|---:|---:|---:|---:|---:|
| queue_wait_estimate | 7 | 51.71 | 18.0 | 247.0 | 247.0 |
| execution | 7 | 193.57 | 176.0 | 298.0 | 298.0 |
| ingest_latency | 7 | 35.71 | 37.0 | 56.0 | 56.0 |
| slot_refill_latency | 1 | 9.0 | 9.0 | 9.0 | 9.0 |
| workflow_wall_time_observed | 1 | 1736.0 | 1736.0 | 1736.0 | 1736.0 |

## Usage and resource efficiency

- reported: rows=0 input=0 output=0 cache_read=0 model_calls=0 total=None
- estimated: rows=7 input=570 output=335 cache_read=0 model_calls=0 total=905
- unavailable: rows=0 input=None output=None cache_read=None model_calls=None total=None
- Reported tokens per effective output: None
- Estimated tokens per effective output: 905.0
- Worker seconds (usage rows) per effective output: 1.604
- Estimated cost (USD, only if configured): None

## Concurrency (sampled, distinct measures)

- Configured max_running: 4
- Observed max active workers: 2 | max DB running: 2 | max awaiting ingest: 0 | max ready pending: 1
- Observed max in-flight model calls: 0 (observable: False)

## Workflow critical path

- Available: True | total execution duration ms: 1001.0
- Path: repo:split -> repo:analyze:README.md -> repo:patch:propose -> repo:test:v1 -> repo:review:v1

## Integrity

- OK: True | issues: [] | blobs checked: 6 (1296 bytes)

