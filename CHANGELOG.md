# CHANGELOG

## Unreleased

- SQL jobs automatically suspend on returned `JobPendingError` and resume after all referenced children terminate. Wrapped and joined pending errors are supported.
- Added `SQLQueue.Suspend`, `SQLQueue.Dependencies`, `JobStore.Dependencies`, wait-info types and dependency error sentinels. `SQLQueue.Complete` now suspends on pending errors. External implementations of `JobStore` must implement the new method.
- SQL workers retain async outcomes, including terminal authorization failures, for dependency replay. Waiting releases execution capacity without consuming a retry. Pinned outcomes cannot be refreshed or deleted.
- Additive SQLite migration introduces waiting state and dependency tables. Stop old workers before upgrading; dependency children currently require durable queued SQL execution without a TTL. PostgreSQL and worker application migration are separate work.

## [0.1.0] 

- initial commit

