# Verification and dry run

## What it proves
`polymorph verify` checks that the target holds exactly what the pipeline
produces from the current source. It never writes to either database.

## How it works
For every collection:
1. The pipeline's own code (type translation, folding, rules) rebuilds each
   document from the source, so the verifier checks what a run **would write**,
   using the same code path.
2. Each expected document is looked up in MongoDB by `_id`, in batches.
3. Both sides are turned into a **canonical form** and hashed with SHA-256.

The canonical form ignores representation, never content: field order,
`Decimal` versus `Decimal128`, aware versus naive UTC datetimes (compared as
milliseconds) and integer width do not matter. Trailing zeros in decimals and
the order of list elements do matter.

| Result | Meaning |
|---|---|
| matching | present and identical |
| missing | expected but absent from the target |
| mismatched | present but different. The report names the differing top-level **fields**, never their values |
| extra | in the target but not produced by the pipeline |

Rejected and filtered rows are not expected in the target (rejected ones are in
the dead-letter file), so they never count as missing.

### Extras
Extras are counted as `target documents - present documents`. Only when there
are extras does the verifier list them: it makes a second pass over the source
and keeps the ids of the expected documents in a temporary SQLite file (bounded
memory, any key type), then scans the target `_id`s. `--max-differences N`
limits the listing (default 20 per kind and collection).

### Checksums
`source_checksum` is the sum (mod 2^256) of the SHA-256 digests of all expected
documents; `target_checksum` is the same over the documents found in the
target. The sum does not depend on order, so the same data migrated from
PostgreSQL and from MySQL gives the same checksum.

## Row reconciliation (folded joins)
For every embedded table the report shows how many rows are in the table, how
many were consumed by documents, and how many are **unreachable** (in no
document), split into:
- rows with a NULL join column,
- rows pointing to a parent that does not exist,
- rows whose parent exists but is itself unreachable.

Unreachable rows are a **warning**: the documents are correct, but those source
rows were not migrated into this collection. `--strict` turns the warning into
a failure.

## Commands
```bash
polymorph verify pipeline.yaml                  # audit, exit code 3 on differences
polymorph verify pipeline.yaml --strict         # unreachable rows fail too
polymorph run pipeline.yaml                     # ends with the same audit (--no-verify skips it)
polymorph run pipeline.yaml --dry-run           # what would happen, nothing written
```

## Dry run
`run --dry-run` reads the source, applies the whole pipeline and compares with
the target, using the verification engine. It reports how many documents it
would create (not in the target), update (different) and leave unchanged, how
many rows would be rejected or filtered, and how many target documents the
pipeline would not produce (a run keeps them). It writes nothing: no MongoDB
document, no checkpoint, no dead letters, no run folder. The target must be
reachable. Exit code 3 if rows would be rejected.

## Exit codes
| Command | 0 | 3 | 1 |
|---|---|---|---|
| `verify` | identical | differences (or unreachable rows with `--strict`) | error |
| `run` | success and verified | rows rejected, or the audit found differences | error |
| `run --dry-run` | no rejections | rows would be rejected | error |

## Cost and limits
- Both databases are read completely, sequentially. Use `--no-verify` on
  `run` and verify separately for very large migrations.
- A source or target that changes during verification can show false
  differences.
- The run never deletes documents; extras are reported so they can be removed
  deliberately.
- Documents rejected or filtered by a changed configuration stay in the target
  from the earlier run and show up as extras.