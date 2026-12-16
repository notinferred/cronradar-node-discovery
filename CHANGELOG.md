# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.2] - 2026-12-16

### Fixed

- Overlapping node-cron and BullMQ executions now get separate run IDs. A BullMQ retry that finishes on another worker uses the same opaque ID as the original start. Requires `cronradar` 0.1.4 or later.

## [0.1.1] - 2026-12-16

### Fixed

- node-cron now sends `dayMatching: "both"` when syncing tasks and reporting starts. This prevents false missed-run alerts when a schedule restricts both day of the month and day of the week. BullMQ keeps its default rule that either field can match. Requires `cronradar` 0.1.3 or later.

## [0.1.0]

### Added

- `monitorBullMQ({ queues, workers })`: discovers every Job Scheduler of each queue (and legacy repeatable jobs), reconciles them to CronRadar at start and every 15 minutes with one source per queue, and reports start on `active`, completion on `completed`, and failure on `failed` once no retries are left.
- `monitorNodeCron(cron)`: returns a copy of node-cron 3 or 4 whose `schedule` and `createTask` register, sync and report every task, without changing the node-cron module.
- Schedule translation to five-field cron: shortcuts pass through, a seconds field of `0` is dropped, `?` becomes `*` and `7` becomes `0`; seconds other than `0`, `L`, `W`, `#` and BullMQ `every` intervals are skipped with a warning.
- Opt-out with `skip` lists, `{ cronradar: false }` in node-cron options or a BullMQ job template.
- Time-zone warnings against an optional `timeZone`, or when jobs span more than one zone.
