# warrenmq 0.3.0 final qualification result

Date: 2026-07-27

## Summary

The remaining release gates for `0.3.0` were completed successfully.

## Soak tests

- 24-hour soak completed successfully with no reported problems.
- 72-hour soak completed successfully with no reported problems.

24-hour result:

- `confirmed == consumed`
- `remaining_seconds: 0`
- `PASS: soak completed with 22548200 confirmed and 22548200 consumed messages`

## System bundle backup and restore

The system bundle workflow was exercised successfully:

- `bundle-backup` completed successfully.
- `bundle-verify` completed successfully.
- `bundle-restore` completed successfully into fresh target directories.

Restored targets:

- Broker data: `/private/tmp/warrenmq-broker-tYutHB`
- Application data: `/private/tmp/warrenmq-app-LcY7Wa`

Restored state checks:

- SQLite `user_version = 1`
- `submissions = 6`
- `executions = 5`
- `effects = 5`
- `failures = 0`
- `running = 0`
- `missing_effects = 0`

Restored task statuses:

- `published = 1`
- `succeeded = 5`

Restored broker topology:

- `tasks` queue ready: `1`
- `tasks.failed` queue ready: `0`
- exchanges present: `tasks`, `tasks.dlx`, `celeryev`

## Security drill

Security checks passed:

- invalid AMQP credentials rejected
- unauthenticated management metrics rejected
- production Compose network boundary validated

Result:

- `PASS: authentication and production network boundary checks passed`

## Alert drill

Readiness alert drill passed:

- readiness became unhealthy after broker stop
- readiness recovered after broker restart

Result:

- `PASS: readiness alert fired and recovered`

## Rollback drill

Rollback drill was completed by restoring the verified system bundle into fresh directories and validating the restored broker and application state.

## Notes

- The final restore and comparison were performed against the verified archive from the recovery run, using fresh host directories for both broker and application state.
