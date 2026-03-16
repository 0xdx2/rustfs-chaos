# RustFS Chaos Run: `99bae088-cfb4-438b-9b36-7f7e2e2365ed`

| Field | Value |
|---|---|
| Scenario | `rustfs-kind-4x4-all-chaos` |
| Target | `physical` |
| Seed | `20260313` |
| Started | `2026-03-16 08:33:37 UTC` |
| Duration | `494 s` |

## ✅ Verdict: PASS

## Phase Timeline

| Phase | Start | Duration |
|---|---|---|
| `Init` | `08:33:37` | 0.1 s |
| `Baseline` | `08:33:38` | 20.0 s |
| `Warmup` | `08:33:58` | 30.0 s |
| `Inject` | `08:34:28` | 38.6 s |
| `Observe` | `08:35:06` | 60.1 s |
| `Recover` | `08:36:06` | 173.1 s |
| `Inject` | `08:38:59` | 16.0 s |
| `Observe` | `08:39:15` | 60.1 s |
| `Recover` | `08:40:16` | 37.0 s |
| `Validate` | `08:41:48` | 3.8 s |
| `Report` | `08:41:52` | 0.0 s |

## Chaos Injections

| Kind | ID | Injected At |
|---|---|---|
| `PodChaos` | `962d2204-bb74-4b60-bd29-94334e0cbbed` | `08:35:06` |
| `NetworkChaos` | `0a09057f-a6c0-4821-9043-1bcc33b2f909` | `08:39:15` |

## SLO Samples (1 points)

| Metric | Peak |
|---|---|
| max 5xx rate | `100.00%` |
| max P99 GET latency | `0.0 ms` |
| max P99 PUT latency | `0.0 ms` |

## Consistency Validation

| Check | Result |
|---|---|
| Object hash (0/0) | ✅ PASS |
| Metadata listing | ✅ PASS |

## Replay Hints

| Item | Value |
|---|---|
| Workload driver | `MinioWarp` |
| S3 endpoints | `http://localhost:9002` |
| Matrix profiles | `<none>` |
| Lifecycle actions | `<none>` |

Replay notes:
- Use same scenario config + seed to replay deterministic/random order
- For minio_warp, ensure warp binary and args are identical

## Key Events

| Time | Event |
|---|---|
| `08:33:37` | ▶ Phase **Init** started |
| `08:33:38` | ■ Phase **Init** ended (0.1 s) |
| `08:33:38` | ▶ Phase **Baseline** started |
| `08:33:38` | ⚙ Workload phase → **Baseline** |
| `08:33:38` | S3ProbeFailure: service error |
| `08:33:58` | ■ Phase **Baseline** ended (20.0 s) |
| `08:33:58` | ▶ Phase **Warmup** started |
| `08:33:58` | ⚙ Workload phase → **Warmup** |
| `08:34:28` | ■ Phase **Warmup** ended (30.0 s) |
| `08:34:28` | ▶ Phase **Inject** started |
| `08:35:06` | 💥 `osd-podkill-single` (PodChaos) injected → `962d2204-bb74-4b60-bd29-94334e0cbbed` |
| `08:35:06` | ■ Phase **Inject** ended (38.6 s) |
| `08:35:06` | ▶ Phase **Observe** started |
| `08:36:06` | ■ Phase **Observe** ended (60.1 s) |
| `08:36:06` | ▶ Phase **Recover** started |
| `08:38:49` | ✓ `osd-podkill-single` recovered (`962d2204-bb74-4b60-bd29-94334e0cbbed`) |
| `08:38:59` | ■ Phase **Recover** ended (173.1 s) |
| `08:38:59` | ▶ Phase **Inject** started |
| `08:39:15` | 💥 `osd-network-loss-30pct` (NetworkChaos) injected → `0a09057f-a6c0-4821-9043-1bcc33b2f909` |
| `08:39:15` | ■ Phase **Inject** ended (16.0 s) |
| `08:39:15` | ▶ Phase **Observe** started |
| `08:40:16` | ■ Phase **Observe** ended (60.1 s) |
| `08:40:16` | ▶ Phase **Recover** started |
| `08:40:43` | ✓ `osd-network-loss-30pct` recovered (`0a09057f-a6c0-4821-9043-1bcc33b2f909`) |
| `08:40:53` | ■ Phase **Recover** ended (37.0 s) |
| `08:41:48` | ▶ Phase **Validate** started |
| `08:41:52` | ■ Phase **Validate** ended (3.8 s) |
| `08:41:52` | ▶ Phase **Report** started |
| `08:41:52` | ■ Phase **Report** ended (0.0 s) |

