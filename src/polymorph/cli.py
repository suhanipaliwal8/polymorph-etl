"""Command-line interface for PolyMorph ETL."""

import json
import os
from pathlib import Path
from typing import Annotated, Optional

import typer
from bson import json_util

from polymorph import __version__
from polymorph.audit import (
    AUDIT_HEADER,
    PLAN_HEADER,
    AuditReport,
    audit_pipeline,
    format_audit_row,
    format_embed_audit,
    format_plan_embed,
    format_plan_row,
)
from polymorph.checkpoint import CheckpointError, CheckpointStore, checkpoint_path
from polymorph.dlq import DeadLetterError, dead_letter_path, describe_entry, summarize
from polymorph.draft import render_manifest_draft
from polymorph.extractor import ExtractError, extract_batches
from polymorph.inspector import (
    InspectError,
    create_source_engine,
    inspect_database,
    render_text,
)
from polymorph.manifest import MAX_WORKERS, ManifestError, Mode, load_manifest, url_scheme
from polymorph.mongo_loader import LoadError
from polymorph.pipeline import (
    TABLE_HEADER,
    PipelineError,
    format_embedded_row,
    format_footer,
    format_table_row,
    make_counters,
    plan_collection,
    prefetch_children,
    process_document,
    run_pipeline,
)
from polymorph.report import (
    RunFolder,
    build_run_report,
    build_verification,
    render_markdown,
    run_status,
    snapshot_manifest,
    utc_now,
    write_run_artifacts,
)

PREVIEW_SCAN_LIMIT = 10_000
EXIT_ROWS_REJECTED = 3
EXIT_CRASH_INJECTED = 137
DEFAULT_STATE_DIR = Path(".polymorph")
DEFAULT_RUNS_DIR = Path("runs")
DEFAULT_MAX_DIFFERENCES = 20

READ_ERRORS = (PipelineError, InspectError, ExtractError, LoadError)

app = typer.Typer(
    name="polymorph",
    help="Schema-aware ETL and migration engine.",
    no_args_is_help=True,
    add_completion=False,
)


def _fail(message: str) -> typer.Exit:
    """Print an error to stderr and return an Exit(1) for the caller to raise."""
    typer.secho(message, fg=typer.colors.RED, err=True)
    return typer.Exit(code=1)


def _show_version(value: bool) -> None:
    if value:
        typer.echo(f"polymorph {__version__}")
        raise typer.Exit()


def _crash_hook(spec: str):
    """Fault injection for crash-recovery tests and demos: STAGE:N, e.g. written:3.

    The process ends immediately and without any cleanup, like `kill -9`.
    """
    stage, _, number = spec.partition(":")
    if stage not in ("written", "checkpointed") or not number.isdigit() or int(number) < 1:
        raise typer.BadParameter(
            "use STAGE:N with STAGE written or checkpointed and N >= 1, e.g. written:3",
            param_hint="--crash-at",
        )
    target = int(number)
    seen = 0

    def hook(event_stage: str, collection: str, batch_number: int) -> None:
        nonlocal seen
        if event_stage != stage:
            return
        seen += 1
        if seen == target:
            typer.echo(
                f"-- simulated crash at {stage}:{target} ({collection} batch {batch_number})",
                err=True,
            )
            os._exit(EXIT_CRASH_INJECTED)

    return hook


def _dlq_entries(path: Path) -> int | None:
    if not path.exists():
        return None
    try:
        return summarize(path, 0).entries
    except DeadLetterError:
        return None


def show_notes(notes) -> None:
    if notes:
        typer.echo("")
        typer.echo("Notes:")
        for note in notes:
            typer.echo(f"  - {note}")


def show_audit(report: AuditReport, strict: bool = False) -> None:
    """Print the verification result: per collection, the reconciliation, then the verdict."""
    typer.echo(AUDIT_HEADER)
    for audit in report.collections:
        typer.echo(format_audit_row(audit))
        if audit.expected:
            if audit.source_checksum == audit.target_checksum:
                typer.echo(f"  sha256 {audit.source_checksum[:16]}... (source and target agree)")
            else:
                typer.echo(
                    f"  sha256 source {audit.source_checksum[:16]}... "
                    f"target {audit.target_checksum[:16]}..."
                )
        if audit.rejected or audit.filtered:
            typer.echo(
                f"  {audit.rejected:,} rejected and {audit.filtered:,} filtered root row(s) "
                "are not expected in the target"
            )
        for embed in audit.embeds:
            typer.echo(format_embed_audit(embed))

    warned = [(a, e) for a in report.collections for e in a.embeds if e.unreachable]
    if warned:
        typer.echo("")
        for audit, embed in warned:
            typer.secho(
                f"  ! {audit.name}/{embed.table}: {embed.unreachable:,} of {embed.table_rows:,} "
                f"rows are in no document ({embed.null_fk:,} NULL join column, "
                f"{embed.dangling:,} missing parent, {embed.via_unreachable_parent:,} "
                "unreachable parent)",
                fg=typer.colors.YELLOW,
            )

    shown = [(a.name, d) for a in report.collections for d in a.differences]
    if shown:
        typer.echo("")
        typer.echo("Differences (a sample per collection):")
        for name, difference in shown:
            detail = f" fields: {', '.join(difference.fields)}" if difference.fields else ""
            typer.echo(f"  {name}: {difference.kind} id={difference.id}{detail}")

    typer.echo("")
    if report.is_clean(strict):
        suffix = ""
        rejected = report.total("rejected")
        if rejected:
            suffix = f"; {rejected:,} rejected document(s) are correctly absent"
        typer.secho(
            f"Verification PASSED: {report.total('matching'):,} document(s) are identical to "
            f"their source (sha256){suffix}.",
            fg=typer.colors.GREEN,
        )
        return

    parts = []
    for label, name in (("missing", "missing"), ("mismatched", "mismatched"), ("extra", "extra")):
        count = report.total(name)
        if count:
            parts.append(f"{count:,} {label}")
    if strict and report.unreachable_rows:
        parts.append(f"{report.unreachable_rows:,} source row(s) in no document (--strict)")
    typer.secho(f"Verification FAILED: {', '.join(parts)}.", fg=typer.colors.RED)


@app.callback()
def main(
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            callback=_show_version,
            is_eager=True,
            help="Show the version and exit.",
        ),
    ] = False,
) -> None:
    """PolyMorph ETL."""


@app.command()
def validate(
    manifest_path: Annotated[
        Path, typer.Argument(help="Path to the pipeline YAML manifest.")
    ],
) -> None:
    """Check a pipeline manifest without touching any database."""
    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as exc:
        raise _fail(str(exc)) from exc

    typer.secho(f"OK: pipeline '{manifest.name}' is valid.", fg=typer.colors.GREEN)
    typer.echo(f"  mode:   {manifest.mode.value}")
    typer.echo(f"  source: {url_scheme(manifest.source.url)}")
    typer.echo(f"  target: {url_scheme(manifest.target.url)}")
    typer.echo(f"  batch:  {manifest.settings.batch_size} rows")
    if manifest.tables is None and not manifest.collections:
        tables = "all"
    else:
        tables = str(len(manifest.tables or []))
    typer.echo(f"  tables: {tables}")
    if manifest.collections:
        typer.echo(f"  collections: {len(manifest.collections)}")
    rules = sum(len(table_rules) for table_rules in manifest.transforms.values())
    typer.echo(f"  rules:  {rules}")


@app.command("inspect")
def inspect_command(
    source_url: Annotated[
        str,
        typer.Argument(
            envvar="SOURCE_URL",
            show_default=False,
            help=(
                "Source database URL. Prefer setting the SOURCE_URL environment "
                "variable: URLs typed on the command line end up in shell history."
            ),
        ),
    ],
    schema: Annotated[
        Optional[str],
        typer.Option("--schema", help="Database schema to inspect (default schema if omitted)."),
    ] = None,
    no_counts: Annotated[
        bool,
        typer.Option("--no-counts", help="Skip row counts (faster on very large tables)."),
    ] = False,
    generate_manifest: Annotated[
        Optional[Path],
        typer.Option("--generate-manifest", help="Write a draft pipeline manifest to this path."),
    ] = None,
    mode: Annotated[
        Optional[Mode],
        typer.Option("--mode", help="Pipeline mode for the draft manifest."),
    ] = None,
    force: Annotated[
        bool,
        typer.Option("--force", help="Overwrite the manifest file if it already exists."),
    ] = False,
) -> None:
    """Describe a source database: engine, tables, keys, row counts and warnings."""
    if generate_manifest is not None and mode is None:
        raise typer.BadParameter(
            "--mode is required with --generate-manifest", param_hint="--mode"
        )

    try:
        info = inspect_database(source_url, schema=schema, count_rows=not no_counts)
    except InspectError as exc:
        raise _fail(str(exc)) from exc

    typer.echo(render_text(info))

    if generate_manifest is None:
        return

    if not info.tables:
        raise _fail("Cannot generate a manifest: no tables were found.")

    draft = render_manifest_draft(info, mode)
    try:
        # "x" = create exclusively: fails if the file exists, so nothing is overwritten.
        with generate_manifest.open("w" if force else "x", encoding="utf-8") as handle:
            handle.write(draft)
    except FileExistsError as exc:
        raise _fail(f"{generate_manifest} already exists. Use --force to overwrite it.") from exc
    except OSError as exc:
        raise _fail(f"Cannot write {generate_manifest}: {exc.strerror}") from exc

    typer.secho(f"\nDraft manifest written to {generate_manifest}", fg=typer.colors.GREEN)
    typer.echo(f"Next: review it, then run: polymorph validate {generate_manifest}")


@app.command()
def preview(
    table_name: Annotated[
        str,
        typer.Argument(
            metavar="TABLE",
            help="Table to read (with --manifest: a table or a collection of the manifest).",
        ),
    ],
    source_url: Annotated[
        Optional[str],
        typer.Option(
            "--source-url",
            envvar="SOURCE_URL",
            show_default=False,
            help="Source database URL (or set the SOURCE_URL environment variable).",
        ),
    ] = None,
    manifest_path: Annotated[
        Optional[Path],
        typer.Option(
            "--manifest",
            help=(
                "Apply this pipeline's folding, type translation and transform rules "
                "and print the documents MongoDB would receive."
            ),
        ),
    ] = None,
    limit: Annotated[
        int, typer.Option("--limit", min=1, help="Maximum number of rows to print.")
    ] = 5,
    batch_size: Annotated[
        int, typer.Option("--batch-size", min=1, help="Rows fetched per query.")
    ] = 1000,
    schema: Annotated[
        Optional[str],
        typer.Option("--schema", help="Database schema (default schema if omitted)."),
    ] = None,
) -> None:
    """Print the first rows of a table as JSON lines, read with keyset pagination.

    Rows go to stdout; progress and notes go to stderr, so output stays pipeable.
    """
    manifest = None
    if manifest_path is not None:
        try:
            manifest = load_manifest(manifest_path)
        except ManifestError as exc:
            raise _fail(str(exc)) from exc
        source_url = manifest.source.url

    if source_url is None:
        raise typer.BadParameter(
            "provide --source-url (or set SOURCE_URL), or use --manifest",
            param_hint="--source-url",
        )

    try:
        engine = create_source_engine(source_url)
    except InspectError as exc:
        raise _fail(str(exc)) from exc

    shown = scanned = rejected = filtered = 0
    try:
        plan = None
        counters = {}
        root_table = table_name
        if manifest is not None:
            plan = plan_collection(engine, table_name, manifest)
            root_table = plan.root.name
            counters = make_counters(plan)
            for note in plan.notes:
                typer.echo(f"-- note: {note}", err=True)

        if plan is not None:
            fetch_size = min(batch_size, max(limit * 5, 50))
        else:
            fetch_size = min(batch_size, limit)

        stop = False
        batches = extract_batches(engine, root_table, batch_size=fetch_size, schema=schema)
        for number, batch in enumerate(batches, start=1):
            typer.echo(
                f"-- batch {number}: {len(batch.rows)} rows fetched, cursor={batch.cursor}",
                err=True,
            )
            groups = {}
            if plan is not None:
                prefetch_children(engine, plan.embeds, batch.rows, groups)

            for row in batch.rows:
                scanned += 1
                if plan is None:
                    typer.echo(json.dumps(row, default=str, ensure_ascii=False))
                else:
                    outcome = process_document(plan, row, groups, counters)
                    if outcome.rejection is not None:
                        rejected += 1
                        typer.echo(f"-- row rejected: {outcome.rejection}", err=True)
                        continue
                    if outcome.document is None:
                        filtered += 1
                        continue
                    typer.echo(json_util.dumps(outcome.document, ensure_ascii=False))
                shown += 1
                if shown >= limit:
                    stop = True
                    break
            if stop:
                break
            if scanned >= PREVIEW_SCAN_LIMIT:
                typer.echo(f"-- stopped after scanning {scanned:,} rows", err=True)
                break

        if plan is not None:
            typer.echo(
                f"-- {shown} shown, {filtered} filtered, {rejected} rejected "
                f"({scanned} rows scanned)",
                err=True,
            )
    except (PipelineError, ExtractError, InspectError) as exc:
        raise _fail(str(exc)) from exc
    finally:
        engine.dispose()


def _dry_run(manifest) -> None:
    """Show what a run would do. Nothing is written anywhere."""
    typer.echo(
        f"Dry run of pipeline '{manifest.name}': {url_scheme(manifest.source.url)} -> "
        f"{url_scheme(manifest.target.url)}. Nothing is written."
    )
    try:
        report = audit_pipeline(manifest)
    except READ_ERRORS as exc:
        raise _fail(str(exc)) from exc

    show_notes(report.notes)
    typer.echo("")
    typer.echo(PLAN_HEADER)
    for audit in report.collections:
        typer.echo(format_plan_row(audit))
        for embed in audit.embeds:
            typer.echo(format_plan_embed(embed))
        if audit.rejected:
            typer.echo(f"  ! {audit.rejected:,} row(s) would be rejected; first reasons:")
            for sample in audit.reject_samples[:5]:
                typer.echo(f"      - {sample}")
        if audit.extra:
            typer.echo(
                f"  note: {audit.extra:,} document(s) already in '{audit.name}' are not produced "
                "by this pipeline; a run keeps them (use `polymorph verify` to list them)"
            )

    rejected = report.total("rejected")
    typer.echo("")
    typer.secho(
        f"Would create {report.total('missing'):,}, update {report.total('mismatched'):,} "
        f"and leave {report.total('matching'):,} document(s) unchanged; "
        f"{rejected:,} rejected, {report.total('filtered'):,} filtered.",
        fg=typer.colors.YELLOW if rejected else typer.colors.GREEN,
    )
    typer.echo("Nothing was written. Run without --dry-run to migrate.")
    if rejected:
        raise typer.Exit(code=EXIT_ROWS_REJECTED)


@app.command()
def run(
    manifest_path: Annotated[
        Path, typer.Argument(help="Path to the pipeline YAML manifest.")
    ],
    state_dir: Annotated[
        Path,
        typer.Option("--state-dir", help="Folder for checkpoint and dead-letter files."),
    ] = DEFAULT_STATE_DIR,
    fresh: Annotated[
        bool,
        typer.Option("--fresh", help="Discard saved progress and start from the beginning."),
    ] = False,
    no_checkpoint: Annotated[
        bool,
        typer.Option("--no-checkpoint", help="Do not save or use checkpoints."),
    ] = False,
    dlq_file: Annotated[
        Optional[Path],
        typer.Option(
            "--dlq-file",
            help="Where to record rejected documents "
            "(default: <state-dir>/<pipeline>.dlq_errors.jsonl).",
        ),
    ] = None,
    workers: Annotated[
        Optional[int],
        typer.Option(
            "--workers",
            min=1,
            max=MAX_WORKERS,
            help="Parallel workers (default: settings.workers, which defaults to 1).",
        ),
    ] = None,
    runs_dir: Annotated[
        Path,
        typer.Option("--runs-dir", help="Folder for run folders (reports, snapshot, verification)."),
    ] = DEFAULT_RUNS_DIR,
    no_report: Annotated[
        bool,
        typer.Option("--no-report", help="Do not write a run folder."),
    ] = False,
    no_verify: Annotated[
        bool,
        typer.Option("--no-verify", help="Skip the verification audit at the end of the run."),
    ] = False,
    strict: Annotated[
        bool,
        typer.Option("--strict", help="Verification also fails when source rows are in no document."),
    ] = False,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Show what would happen and write nothing."),
    ] = False,
    crash_at: Annotated[
        Optional[str],
        typer.Option(
            "--crash-at",
            hidden=True,
            help="Fault injection: end the process at STAGE:N (written:3 or checkpointed:3).",
        ),
    ] = None,
) -> None:
    """Run a pipeline: read the source in batches and load it into the target.

    Progress is checkpointed after every batch. If the run is interrupted,
    running the same command again resumes from the last checkpoint. Rejected
    documents are recorded in a dead-letter file, and the run ends with a
    verification audit and a report in runs/<run id>/.
    """
    if fresh and no_checkpoint:
        raise typer.BadParameter(
            "--fresh and --no-checkpoint cannot be combined", param_hint="--fresh"
        )
    if dry_run and (fresh or crash_at is not None):
        raise typer.BadParameter(
            "--dry-run cannot be combined with --fresh or --crash-at", param_hint="--dry-run"
        )
    crash_hook = _crash_hook(crash_at) if crash_at is not None else None

    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as exc:
        raise _fail(str(exc)) from exc

    if dry_run:
        _dry_run(manifest)
        return

    effective_workers = workers if workers is not None else manifest.settings.workers
    mode_text = manifest.mode.value + (
        f", {effective_workers} workers" if effective_workers > 1 else ""
    )
    typer.echo(
        f"Pipeline '{manifest.name}': {url_scheme(manifest.source.url)} -> "
        f"{url_scheme(manifest.target.url)} ({mode_text})"
    )

    checkpoint_dir = None if no_checkpoint else state_dir
    dead_letters = dlq_file or dead_letter_path(state_dir, manifest.name)
    started = utc_now()

    folder = None
    if not no_report:
        folder = RunFolder.create(runs_dir, manifest.name, now=started)
        folder.write_text("manifest.snapshot.yaml", snapshot_manifest(manifest))
        folder.write_json(
            "run_report.json",
            build_run_report(
                run_id=folder.run_id, manifest=manifest, status="running",
                started_at=started, workers=effective_workers,
            ),
        )
        typer.echo(f"Run folder: {folder.path}")

    def record_failure(message: str) -> None:
        """Replace the 'running' report with a 'failed' one."""
        if folder is None:
            return
        write_run_artifacts(
            folder,
            build_run_report(
                run_id=folder.run_id, manifest=manifest, status="failed", started_at=started,
                finished_at=utc_now(), workers=effective_workers,
                dlq_entries=_dlq_entries(dead_letters), error=message,
            ),
            None,
            dead_letters,
        )

    header_printed = False
    notices_printed = False

    def show_notice(message: str) -> None:
        nonlocal notices_printed
        if not notices_printed:
            typer.echo("")
            typer.echo("Checkpoint:")
            notices_printed = True
        typer.echo(f"  - {message}")

    def show_table(result) -> None:
        nonlocal header_printed
        if not header_printed:
            typer.echo("")
            typer.echo(TABLE_HEADER)
            header_printed = True
        typer.echo(format_table_row(result))
        if result.skipped:
            typer.echo("  (finished by the interrupted run; not run again)")
        elif result.resumed:
            typer.echo("  (resumed from a checkpoint; counts include the earlier part)")
        for embedded in result.embedded:
            typer.echo(format_embedded_row(embedded))
        if result.rejected:
            shown = len(result.rejection_samples)
            typer.echo(f"  ! {result.rejected:,} row(s) rejected; first {shown} reason(s):")
            for sample in result.rejection_samples:
                typer.echo(f"      - {sample}")

    try:
        summary = run_pipeline(
            manifest,
            on_plan=show_notes,
            on_table_done=show_table,
            state_dir=checkpoint_dir,
            fresh=fresh,
            on_notice=show_notice,
            on_batch=crash_hook,
            dlq_path=dead_letters,
        )
    except (*READ_ERRORS, CheckpointError, DeadLetterError) as exc:
        if not isinstance(exc, (CheckpointError, DeadLetterError)):
            if checkpoint_dir is not None:
                typer.echo(
                    "\nSaved progress is kept. Re-run the same command to resume from the "
                    "last checkpoint (add --fresh to start over).",
                    err=True,
                )
            elif header_printed:
                typer.echo(
                    "\nSome collections were already written. Re-running the same command "
                    "is safe: writes are idempotent.",
                    err=True,
                )
            if dead_letters.exists() and dead_letters.stat().st_size > 0:
                typer.echo(f"The rejected row is recorded in {dead_letters}", err=True)
        record_failure(str(exc))
        raise _fail(str(exc)) from exc

    typer.echo("")
    color = typer.colors.YELLOW if summary.rejected else typer.colors.GREEN
    typer.secho(format_footer(summary), fg=color)

    if summary.rejected:
        plural = "entry" if summary.rejected == 1 else "entries"
        typer.echo(f"Dead-letter file: {dead_letters} ({summary.rejected:,} {plural})")
        typer.echo(f"Inspect it with: polymorph dlq {manifest_path} --file {dead_letters}")
        typer.secho(
            f"{summary.rejected:,} document(s)/row(s) were rejected and skipped "
            "(settings.on_row_error: skip). Every one is recorded in the dead-letter file.",
            fg=typer.colors.YELLOW,
            err=True,
        )

    audit = None
    verification_state = "skipped"
    if not no_verify:
        typer.echo("")
        typer.echo("Verifying the target against the source (sha256)...")
        try:
            audit = audit_pipeline(manifest)
        except READ_ERRORS as exc:
            record_failure(f"verification could not run: {exc}")
            raise _fail(f"Verification could not run: {exc}") from exc
        typer.echo("")
        show_audit(audit, strict)
        verification_state = "passed" if audit.is_clean(strict) else "failed"

    clean = audit is None or audit.is_clean(strict)
    if folder is not None:
        finished = utc_now()
        verification = (
            build_verification(audit, run_id=folder.run_id, manifest=manifest,
                               checked_at=finished, strict=strict)
            if audit is not None else None
        )
        status = run_status(
            rejected=summary.rejected,
            verification_passed=None if audit is None else clean,
            error=None,
        )
        write_run_artifacts(
            folder,
            build_run_report(
                run_id=folder.run_id, manifest=manifest, status=status, started_at=started,
                finished_at=finished, summary=summary, workers=effective_workers,
                dlq_entries=_dlq_entries(dead_letters), verification=verification,
                verification_state=verification_state,
            ),
            verification,
            dead_letters,
        )
        typer.echo(f"Report: {folder.path / 'report.md'}")

    if summary.rejected or not clean:
        raise typer.Exit(code=EXIT_ROWS_REJECTED)


@app.command()
def verify(
    manifest_path: Annotated[
        Path, typer.Argument(help="Path to the pipeline YAML manifest.")
    ],
    runs_dir: Annotated[
        Path,
        typer.Option("--runs-dir", help="Folder for run folders (reports, snapshot, verification)."),
    ] = DEFAULT_RUNS_DIR,
    no_report: Annotated[
        bool,
        typer.Option("--no-report", help="Do not write a run folder."),
    ] = False,
    strict: Annotated[
        bool,
        typer.Option("--strict", help="Also fail when source rows are in no document."),
    ] = False,
    max_differences: Annotated[
        int,
        typer.Option("--max-differences", min=0, help="How many differences to list per kind and collection."),
    ] = DEFAULT_MAX_DIFFERENCES,
) -> None:
    """Check that the target holds exactly what the pipeline would write (SHA-256 per document).

    Reads the source and the target, writes to neither. Exit code 3 on differences.
    """
    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as exc:
        raise _fail(str(exc)) from exc

    typer.echo(
        f"Verifying pipeline '{manifest.name}': {url_scheme(manifest.source.url)} -> "
        f"{url_scheme(manifest.target.url)}"
    )
    started = utc_now()
    try:
        report = audit_pipeline(manifest, sample_limit=max_differences)
    except READ_ERRORS as exc:
        raise _fail(str(exc)) from exc

    show_notes(report.notes)
    typer.echo("")
    show_audit(report, strict)

    if not no_report:
        folder = RunFolder.create(runs_dir, manifest.name, suffix="-verify", now=started)
        folder.write_text("manifest.snapshot.yaml", snapshot_manifest(manifest))
        verification = build_verification(
            report, run_id=folder.run_id, manifest=manifest, checked_at=utc_now(), strict=strict
        )
        folder.write_json("verification.json", verification)
        folder.write_text("report.md", render_markdown(None, verification))
        typer.echo(f"Report: {folder.path / 'verification.json'}")

    if not report.is_clean(strict):
        raise typer.Exit(code=EXIT_ROWS_REJECTED)


def _entries_text(count: int) -> str:
    return f"{count:,} {'entry' if count == 1 else 'entries'}"


@app.command()
def status(
    manifest_path: Annotated[
        Path, typer.Argument(help="Path to the pipeline YAML manifest.")
    ],
    state_dir: Annotated[
        Path,
        typer.Option("--state-dir", help="Folder for checkpoint and dead-letter files."),
    ] = DEFAULT_STATE_DIR,
) -> None:
    """Show the saved progress of an interrupted run and the dead-letter file."""
    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as exc:
        raise _fail(str(exc)) from exc

    def show_dead_letters() -> None:
        path = dead_letter_path(state_dir, manifest.name)
        if path.exists():
            try:
                count = summarize(path, 0).entries
            except DeadLetterError as exc:
                raise _fail(str(exc)) from exc
            typer.echo(f"Dead-letter file: {path} ({_entries_text(count)})")

    none_saved = (
        f"Pipeline '{manifest.name}': no saved progress. The next run starts from the beginning."
    )
    path = checkpoint_path(state_dir, manifest.name)
    if not path.exists():
        typer.echo(none_saved)
        show_dead_letters()
        return

    try:
        with CheckpointStore(path) as store:
            states = store.load()
    except CheckpointError as exc:
        raise _fail(str(exc)) from exc

    if not states:
        typer.echo(none_saved)
        show_dead_letters()
        return

    typer.echo(f"Pipeline '{manifest.name}': saved progress of an interrupted run")
    typer.echo("")
    typer.echo(f"{'COLLECTION':<26}{'STATUS':<14}{'ROWS DONE':>10}   LAST UPDATE (UTC)")
    for name, state in sorted(states.items()):
        label = "completed" if state.status == "done" else "in progress"
        typer.echo(f"{name:<26}{label:<14}{state.progress.rows_read:>10,}   {state.updated_at}")
    typer.echo("")
    show_dead_letters()
    typer.echo("Re-run the same command to resume, or add --fresh to start over.")


@app.command("dlq")
def dlq_command(
    manifest_path: Annotated[
        Path, typer.Argument(help="Path to the pipeline YAML manifest.")
    ],
    state_dir: Annotated[
        Path,
        typer.Option("--state-dir", help="Folder for checkpoint and dead-letter files."),
    ] = DEFAULT_STATE_DIR,
    file: Annotated[
        Optional[Path],
        typer.Option("--file", help="Read this dead-letter file instead of the default one."),
    ] = None,
    limit: Annotated[
        int, typer.Option("--limit", min=0, help="How many entries to show in full.")
    ] = 5,
) -> None:
    """Summarise the dead-letter file: which documents were rejected, and why."""
    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as exc:
        raise _fail(str(exc)) from exc

    path = file or dead_letter_path(state_dir, manifest.name)
    if not path.exists():
        raise _fail(f"No dead-letter file at {path}. `polymorph run` creates it.")

    try:
        summary = summarize(path, limit)
    except DeadLetterError as exc:
        raise _fail(str(exc)) from exc

    typer.echo(f"Dead-letter file: {path}")
    if summary.entries == 0 and summary.unreadable == 0:
        typer.echo("No rejected rows.")
        return

    line = _entries_text(summary.entries)
    if summary.unreadable:
        line += f", {summary.unreadable} unreadable line(s)"
    typer.echo(line)
    typer.echo("")
    typer.echo(f"{'COLLECTION':<22}{'STAGE':<11}{'TABLE':<20}{'COUNT':>6}  REASON")
    for (collection, stage, table, reason), count in summary.groups:
        typer.echo(f"{collection:<22}{stage:<11}{table:<20}{count:>6}  {reason}")

    if summary.first:
        typer.echo("")
        typer.echo(f"First {len(summary.first)}:")
        for entry in summary.first:
            typer.echo(f"  {describe_entry(entry)}")