# Run folders and reports

Every `run` and `verify` writes a folder (`--runs-dir`, default `runs/`;
`--no-report` disables it):

```
runs/20261128T101500Z-shop-folded/
  manifest.snapshot.yaml   the pipeline that ran, secrets redacted
  run_report.json          machine-readable summary (run only)
  report.md                the same for people
  verification.json        the audit result
  dlq_errors.jsonl         copy of the dead-letter file (run only)
```
`verify` writes `runs/<time>-<pipeline>-verify/` with the snapshot,
`verification.json` and `report.md`.

## Lifecycle
The folder and `run_report.json` (status `running`) are created before the run
starts. A run that is killed leaves `running` behind. A finished or failed run
replaces the file atomically, so readers never see a half-written report. A run
that resumes after a crash starts a new folder; its counts include the earlier
part, as in the run output.

## `run_report.json`
```json
{
  "report_version": 1,
  "kind": "run",
  "run_id": "20261128T101500Z-shop-folded",
  "pipeline": "shop-folded",
  "mode": "sql-to-nosql",
  "status": "completed_with_rejects",
  "started_at": "2026-11-28T10:15:00Z",
  "finished_at": "2026-11-28T10:15:01Z",
  "duration_seconds": 1.2,
  "polymorph_version": "0.1.0",
  "source": {"engine": "postgresql", "database": "shop"},
  "target": {"engine": "mongodb", "database": "shop_folded"},
  "settings": {"batch_size": 500, "workers": 1, "on_row_error": "skip"},
  "resumed": false,
  "collections": [
    {"name": "customers", "documents_read": 200, "filtered": 0, "rejected": 1,
     "created": 199, "updated": 0, "unchanged": 0, "resumed": false, "skipped": false,
     "embedded": [{"label": "customers.orders", "table": "orders", "depth": 1,
                   "rows_read": 410, "filtered": 0, "rejected": 0}]}
  ],
  "totals": {"source_rows_read": 1649, "filtered": 0, "rejected_documents": 1},
  "dead_letters": {"file": "dlq_errors.jsonl", "entries": 1},
  "verification": {"status": "passed", "file": "verification.json",
                   "documents_expected": 199, "matching": 199, "missing": 0,
                   "mismatched": 0, "extra": 0},
  "error": null
}
```

| `status` | Meaning |
|---|---|
| `running` | not finished (or the process was killed) |
| `completed` | finished, verified, nothing rejected |
| `completed_with_rejects` | finished and verified, some documents were rejected |
| `verification_failed` | the audit found differences |
| `failed` | the run (or the audit) stopped with an error; see `error` |

`verification.status` is `passed`, `failed`, `skipped` (`--no-verify`) or
`not run`.

## `verification.json`
`status`, `strict`, `algorithm` (`sha256`), `totals` (`documents_expected`,
`matching`, `missing`, `mismatched`, `extra`, `rejected_documents`,
`filtered_rows`, `unreachable_rows`) and one entry per collection with its
counts, `source_checksum`, `target_checksum`, the reconciliation of every
embedded table, a sample of `differences` (`kind`, `id`, `fields`) and a sample
of rejection reasons.

## Secrets
`manifest.snapshot.yaml` is written from the resolved manifest: passwords in
connection URLs and hash salts become `***`. Reports contain table names,
keys, counts and reasons, never row values.