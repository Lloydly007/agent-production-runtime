# APR runtime report

- Generated: 2026-12-23T10:22:53.594+00:00
- Application: knowledge-base-demo
- Runtime directory: D:\APR\runs\kb-demo
- Config hash: 54ca69e0d11a602bf5040eb608b1d3f234dee3b617339b107e519ccc2f854632
- Paused: False

## Tasks and effective outputs

- Tasks: 10 | by status: {'succeeded': 10}
- Attempts: 10 | tasks with retries: 0 | retry rate: 0.0
- Rework tasks: 1/1 succeeded | rework rate: 0.1
- Failures by error class: {}
- Effective outputs (submissions): 4 | artifact versions: 5
- Reviews: 5 | by gate/verdict: {'independent_review': {'revise': 1, 'pass': 4}}

## Timings (milliseconds)

| Metric | n | avg | p50 | p95 | max |
|---|---:|---:|---:|---:|---:|
| queue_wait_estimate | 10 | 42.8 | 36.0 | 83.0 | 83.0 |
| execution | 10 | 6.6 | 5.0 | 19.0 | 19.0 |
| ingest_latency | 10 | 40.3 | 45.0 | 52.0 | 52.0 |
| slot_refill_latency | 4 | 11.0 | 9.0 | 16.0 | 16.0 |
| workflow_wall_time_observed | 1 | 488.0 | 488.0 | 488.0 | 488.0 |

## Usage and resource efficiency

- reported: rows=0 input=0 output=0 cache_read=0 model_calls=0 total=None
- estimated: rows=10 input=1130 output=580 cache_read=0 model_calls=0 total=1710
- unavailable: rows=0 input=None output=None cache_read=None model_calls=None total=None
- Reported tokens per effective output: None
- Estimated tokens per effective output: 427.5
- Worker seconds (usage rows) per effective output: 0.1165
- Estimated cost (USD, only if configured): None

## Concurrency (sampled, distinct measures)

- Configured max_running: 4
- Observed max active workers: 0 | max DB running: 2 | max awaiting ingest: 2 | max ready pending: 2
- Observed max in-flight model calls: 0 (observable: False)

## Workflow critical path

- Available: True | total execution duration ms: 25.0
- Path: kb:respiration:generate -> kb:respiration:audit:v1

## Integrity

- OK: True | issues: [] | blobs checked: 5 (2559 bytes)

