# APR runtime report

- Generated: 2026-12-23T10:23:01.064+00:00
- Application: research-report-demo
- Runtime directory: D:\APR\runs\research-demo
- Config hash: e435fc382f1e803a1d97dcb3e8608d6622f737227baf4da2dd6fcecb4289a4de
- Paused: False

## Tasks and effective outputs

- Tasks: 14 | by status: {'succeeded': 14}
- Attempts: 14 | tasks with retries: 0 | retry rate: 0.0
- Rework tasks: 1/1 succeeded | rework rate: 0.0714
- Failures by error class: {}
- Effective outputs (submissions): 1 | artifact versions: 8
- Reviews: 6 | by gate/verdict: {'evidence_verified': {'pass': 4}, 'independent_review': {'revise': 1, 'pass': 1}}

## Timings (milliseconds)

| Metric | n | avg | p50 | p95 | max |
|---|---:|---:|---:|---:|---:|
| queue_wait_estimate | 14 | 46.71 | 27.0 | 127.0 | 127.0 |
| execution | 14 | 6.21 | 6.0 | 14.0 | 14.0 |
| ingest_latency | 14 | 36.71 | 38.0 | 53.0 | 53.0 |
| slot_refill_latency | 3 | 9.33 | 9.0 | 10.0 | 10.0 |
| workflow_wall_time_observed | 1 | 1157.0 | 1157.0 | 1157.0 | 1157.0 |

## Usage and resource efficiency

- reported: rows=0 input=0 output=0 cache_read=0 model_calls=0 total=None
- estimated: rows=14 input=1770 output=1030 cache_read=0 model_calls=0 total=2800
- unavailable: rows=0 input=None output=None cache_read=None model_calls=None total=None
- Reported tokens per effective output: None
- Estimated tokens per effective output: 2800.0
- Worker seconds (usage rows) per effective output: 0.589
- Estimated cost (USD, only if configured): None

## Concurrency (sampled, distinct measures)

- Configured max_running: 4
- Observed max active workers: 1 | max DB running: 1 | max awaiting ingest: 2 | max ready pending: 3
- Observed max in-flight model calls: 0 (observable: False)

## Workflow critical path

- Available: True | total execution duration ms: 59.0
- Path: research:plan -> research:collect:evapotranspiration -> research:verify:evapotranspiration:v1 -> research:analyze -> research:report:v1 -> research:review:v1 -> research:revise:v1 -> research:review:v2

## Integrity

- OK: True | issues: [] | blobs checked: 8 (9336 bytes)

