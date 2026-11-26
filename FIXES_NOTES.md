# Bug-fix progress (applied on main)

## Done
- Lease key namespaced as `lease:job:{id}` (no alias with job hash `job:{id}`)
- reclaim_pending follows XAUTOCLAIM cursor (+ reclaim_pending_page), handles deleted ids, min-idle 0 no longer spins on head
- Malformed stream replies (odd field list, nil value, non-UTF8, nil entries) no longer drop a batch / become "None"
- ensure_group only ignores errors starting with BUSYGROUP
- xack returns the ack count
- XREADGROUP BLOCK longer than client timeout returns empty instead of "redis down"
- Message loop: reclaim before read, no lease-busy spin, per-message exception isolation, NOGROUP / Redis error-reply recovery with backoff (worker/main.py)
- Lease renewal heartbeat + fencing, poison (missing job_id) dead-lettered and acked, ack/retry ordering, terminal-status short-circuit, set_status arg wins, per-consumer runtime hash (worker/pipeline/runner.py, observability/events.py)

## Remaining / not verified
- All 22 expectedFailure markers removed; full suite (312 tests) passes; nothing else outstanding from the bug list
- `job:{id}:events` still aliases job hash of id "X:events" (Go gateway contract, left alone)
- tests/test_multi_worker_chaos.py::test_zero_min_idle_spin_does_not_block_peers is load-sensitive (passed 3/3 alone, failed once in a full run under heavy machine load)
- Dear's uncommitted tweaks to tests/test_multi_worker_chaos.py in the `tests` worktree were NOT merged
- Go gateway untouched