# Version 0.3.0 qualification record

Record the exact commit, host, filesystem, container runtime, payload profile,
task duration, application SLA, and injected-fault schedule for every run.

Required sequence:

1. Run the full release gate and fault/security/restore drills.
2. Run `python3 scripts/soak.py --hours 24` with `sync_writes: true`.
3. Investigate every missing ID, duplicate effect, unexpected DLQ item, storage
   error, memory/goroutine trend, and failure to drain backlog.
4. Run `python3 scripts/soak.py --hours 72` with scheduled broker and worker
   restarts, controlled transient failures, permanent failures, and backups.
5. Attach metric snapshots and the final ID/effect reconciliation.

`main` must not advance until both runs report zero missing confirmed task IDs,
zero duplicate business effects, bounded resource growth, expected DLQ routing,
and recovery within the agreed SLA.
