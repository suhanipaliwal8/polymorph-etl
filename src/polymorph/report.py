"""Run folders and reports: JSON for machines, Markdown for people."""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import yaml
from sqlalchemy.engine import make_url

from polymorph import __version__
from polymorph.audit import AuditReport, CollectionAudit
from polymorph.manifest import Manifest
from polymorph.pipeline import RunSummary, TableResult
from polymorph.urls import NOSQL_SCHEMES, url_scheme

REPORT_VERSION = 1
REDACTED = "***"


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(moment: dt.datetime) -> str:
    return moment.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# --- secrets -------------------------------------------------------------------------------------


def redact_url(url: str) -> str:
    """Hide the password of a connection URL: user:secret@host becomes user:***@host."""
    parts = urlsplit(url)
    if "@" not in parts.netloc:
        return url
    userinfo, _, host = parts.netloc.rpartition("@")
    if ":" not in userinfo:
        return url
    user = userinfo.partition(":")[0]
    return urlunsplit(parts._replace(netloc=f"{user}:{REDACTED}@{host}"))


def _redact_salts(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: (REDACTED if key == "salt" and isinstance(item, str) else _redact_salts(item))
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_salts(item) for item in value]
    return value


def snapshot_manifest(manifest: Manifest) -> str:
    """The pipeline that ran, as YAML, with passwords and salts hidden."""
    data = manifest.model_dump(mode="json", by_alias=True, exclude_none=True)
    data["source"]["url"] = redact_url(data["source"]["url"])
    data["target"]["url"] = redact_url(data["target"]["url"])
    data = _redact_salts(data)
    header = "# Snapshot of the pipeline that ran. Passwords and salts are hidden.\n"
    return header + yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


# --- the run folder ---------------------------------------------------------------------------------


def _atomic_write(path: Path, data: bytes) -> None:
    """Write to a temporary name, then rename: readers never see half a file."""
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


class RunFolder:
    def __init__(self, path: Path, run_id: str) -> None:
        self.path = path
        self.run_id = run_id

    @classmethod
    def create(
        cls,
        runs_dir: Path,
        pipeline: str,
        suffix: str = "",
        now: dt.datetime | None = None,
    ) -> RunFolder:
        moment = (now or utc_now()).astimezone(dt.timezone.utc)
        base = f"{moment:%Y%m%dT%H%M%SZ}-{pipeline}{suffix}"
        runs_dir.mkdir(parents=True, exist_ok=True)
        for attempt in range(1, 1000):
            run_id = base if attempt == 1 else f"{base}-{attempt}"
            path = runs_dir / run_id
            try:
                path.mkdir()
            except FileExistsError:
                continue
            return cls(path, run_id)
        raise OSError(f"could not create a run folder in {runs_dir}")

    def write_json(self, name: str, data: Any) -> Path:
        target = self.path / name
        _atomic_write(target, (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8"))
        return target

    def write_text(self, name: str, text: str) -> Path:
        target = self.path / name
        _atomic_write(target, text.encode("utf-8"))
        return target

    def copy_in(self, source: Path, name: str) -> bool:
        """Copy an existing file into the folder. Returns False when there is nothing to copy."""
        if not source.exists():
            return False
        shutil.copyfile(source, self.path / name)
        return True


# --- building the reports -------------------------------------------------------------------------------


def _endpoint(url: str) -> dict[str, Any]:
    scheme = url_scheme(url)
    database: str | None
    try:
        if scheme in NOSQL_SCHEMES:
            database = urlsplit(url).path.lstrip("/") or None
        else:
            database = make_url(url).database
    except Exception:  # a malformed URL must never break reporting
        database = None
    return {"engine": scheme, "database": database}


def run_status(*, rejected: int, verification_passed: bool | None, error: str | None) -> str:
    if error is not None:
        return "failed"
    if verification_passed is False:
        return "verification_failed"
    if rejected > 0:
        return "completed_with_rejects"
    return "completed"


def _collection_result(result: TableResult) -> dict[str, Any]:
    return {
        "name": result.table,
        "documents_read": result.rows_read,
        "filtered": result.filtered,
        "rejected": result.rejected,
        "created": result.created,
        "updated": result.updated,
        "unchanged": result.unchanged,
        "resumed": result.resumed,
        "skipped": result.skipped,
        "embedded": [
            {
                "label": e.label,
                "table": e.table,
                "depth": e.depth,
                "rows_read": e.rows_read,
                "filtered": e.filtered,
                "rejected": e.rejected,
            }
            for e in result.embedded
        ],
    }


def _verification_summary(verification: dict[str, Any] | None, state: str) -> dict[str, Any]:
    if verification is None:
        return {"status": state}
    totals = verification["totals"]
    return {
        "status": verification["status"],
        "file": "verification.json",
        **{key: totals[key] for key in ("documents_expected", "matching", "missing", "mismatched", "extra")},
    }


def build_run_report(
    *,
    run_id: str,
    manifest: Manifest,
    status: str,
    started_at: dt.datetime,
    finished_at: dt.datetime | None = None,
    summary: RunSummary | None = None,
    workers: int = 1,
    dlq_entries: int | None = None,
    verification: dict[str, Any] | None = None,
    verification_state: str = "not run",
    error: str | None = None,
) -> dict[str, Any]:
    results = summary.tables if summary is not None else ()
    duration = (finished_at - started_at).total_seconds() if finished_at is not None else None
    return {
        "report_version": REPORT_VERSION,
        "kind": "run",
        "run_id": run_id,
        "pipeline": manifest.name,
        "mode": manifest.mode.value,
        "status": status,
        "started_at": iso(started_at),
        "finished_at": iso(finished_at) if finished_at is not None else None,
        "duration_seconds": round(duration, 3) if duration is not None else None,
        "polymorph_version": __version__,
        "source": _endpoint(manifest.source.url),
        "target": _endpoint(manifest.target.url),
        "settings": {
            "batch_size": manifest.settings.batch_size,
            "workers": workers,
            "on_row_error": manifest.settings.on_row_error.value,
        },
        "resumed": any(result.resumed or result.skipped for result in results),
        "collections": [_collection_result(result) for result in results],
        "totals": {
            "source_rows_read": summary.rows_read if summary is not None else 0,
            "filtered": summary.filtered if summary is not None else 0,
            "rejected_documents": summary.rejected if summary is not None else 0,
        },
        "dead_letters": (
            None
            if dlq_entries is None
            else {"file": "dlq_errors.jsonl", "entries": dlq_entries}
        ),
        "verification": _verification_summary(verification, verification_state),
        "error": error,
    }


def _collection_audit(audit: CollectionAudit) -> dict[str, Any]:
    return {
        "name": audit.name,
        "root_table": audit.root_table,
        "status": "passed" if audit.passed else "failed",
        "root_rows": audit.root_rows,
        "root_read": audit.root_read,
        "filtered": audit.filtered,
        "rejected": audit.rejected,
        "expected": audit.expected,
        "matching": audit.matching,
        "missing": audit.missing,
        "mismatched": audit.mismatched,
        "extra": audit.extra,
        "target_documents": audit.target_documents,
        "source_checksum": audit.source_checksum,
        "target_checksum": audit.target_checksum,
        "embedded": [
            {
                "label": e.label,
                "table": e.table,
                "table_rows": e.table_rows,
                "consumed": e.consumed,
                "filtered": e.filtered,
                "rejected": e.rejected,
                "null_fk": e.null_fk,
                "dangling": e.dangling,
                "unreachable_parent": e.via_unreachable_parent,
                "unreachable": e.unreachable,
            }
            for e in audit.embeds
        ],
        "differences": [
            {"kind": d.kind, "id": d.id, "fields": list(d.fields)} for d in audit.differences
        ],
        "rejection_samples": list(audit.reject_samples),
    }


def build_verification(
    audit: AuditReport,
    *,
    run_id: str,
    manifest: Manifest,
    checked_at: dt.datetime,
    strict: bool = False,
) -> dict[str, Any]:
    return {
        "report_version": REPORT_VERSION,
        "kind": "verification",
        "run_id": run_id,
        "pipeline": audit.pipeline,
        "status": "passed" if audit.is_clean(strict) else "failed",
        "strict": strict,
        "checked_at": iso(checked_at),
        "duration_seconds": round(audit.seconds, 3),
        "algorithm": "sha256",
        "source": _endpoint(manifest.source.url),
        "target": {"engine": "mongodb", "database": audit.target_database},
        "totals": {
            "documents_expected": audit.total("expected"),
            "matching": audit.total("matching"),
            "missing": audit.total("missing"),
            "mismatched": audit.total("mismatched"),
            "extra": audit.total("extra"),
            "rejected_documents": audit.total("rejected"),
            "filtered_rows": audit.total("filtered"),
            "unreachable_rows": audit.unreachable_rows,
        },
        "collections": [_collection_audit(c) for c in audit.collections],
        "notes": list(audit.notes),
    }


# --- Markdown --------------------------------------------------------------------------------------------


def _cell(value: Any) -> str:
    return str(value).replace("|", "\\|")


def _table(headers: list[str], rows: list[list[Any]]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(_cell(cell) for cell in row) + " |" for row in rows]
    return lines


def _where(info: dict[str, Any]) -> str:
    return f"{info['engine']} / {info['database'] or '?'}"


def render_markdown(report: dict[str, Any] | None, verification: dict[str, Any] | None) -> str:
    """The run report (and/or the verification) as a Markdown document."""
    base = report or verification
    assert base is not None
    lines = [f"# {'Migration' if report else 'Verification'} report: {base['pipeline']}", ""]

    facts = [("Run", base["run_id"]), ("Status", f"**{base['status']}**")]
    if report is not None:
        facts += [
            ("Started", report["started_at"]),
            ("Finished", report["finished_at"] or "(not finished)"),
            ("Duration", f"{report['duration_seconds']:.2f} s" if report["duration_seconds"] is not None else "-"),
            ("Workers", report["settings"]["workers"]),
            ("Resumed from a checkpoint", "yes" if report["resumed"] else "no"),
        ]
    else:
        facts += [("Checked", base["checked_at"])]
    facts += [("Source", _where(base["source"])), ("Target", _where(base["target"]))]
    lines += _table(["", ""], [[name, value] for name, value in facts]) + [""]

    if report is not None and report["collections"]:
        lines += ["## Collections", ""]
        lines += _table(
            ["Collection", "Read", "Filtered", "Rejected", "Created", "Updated", "Unchanged"],
            [
                [c["name"], f"{c['documents_read']:,}", c["filtered"], c["rejected"],
                 f"{c['created']:,}", c["updated"], f"{c['unchanged']:,}"]
                for c in report["collections"]
            ],
        )
        embedded = [(c["name"], e) for c in report["collections"] for e in c["embedded"]]
        if embedded:
            lines += ["", "Embedded tables (source rows consumed by the documents):", ""]
            lines += _table(
                ["Collection", "Table", "Rows read", "Filtered", "Rejected"],
                [[name, e["table"], f"{e['rows_read']:,}", e["filtered"], e["rejected"]] for name, e in embedded],
            )
        lines += [""]

    if report is not None and report["dead_letters"] is not None:
        entries = report["dead_letters"]["entries"]
        lines += ["## Dead letters", "", f"{entries:,} rejected document(s)"
                  + (f", recorded in `{report['dead_letters']['file']}`." if entries else "."), ""]

    if verification is not None:
        totals = verification["totals"]
        lines += [
            "## Verification", "",
            f"Status: **{verification['status']}** (algorithm {verification['algorithm']}). "
            f"{totals['matching']:,} of {totals['documents_expected']:,} expected document(s) are "
            f"identical to their source; {totals['missing']:,} missing, "
            f"{totals['mismatched']:,} mismatched, {totals['extra']:,} extra.",
            "",
        ]
        lines += _table(
            ["Collection", "Expected", "Matching", "Missing", "Mismatched", "Extra", "Checksum (source)"],
            [
                [c["name"], f"{c['expected']:,}", f"{c['matching']:,}", c["missing"], c["mismatched"],
                 c["extra"], f"`{c['source_checksum'][:16]}`"]
                for c in verification["collections"]
            ],
        )
        warnings = [
            (c["name"], e)
            for c in verification["collections"]
            for e in c["embedded"]
            if e["unreachable"]
        ]
        if warnings:
            lines += ["", "Source rows that are in no document:", ""]
            lines += _table(
                ["Collection", "Table", "Rows in table", "In no document", "NULL join column",
                 "Missing parent", "Unreachable parent"],
                [[n, e["table"], f"{e['table_rows']:,}", e["unreachable"], e["null_fk"], e["dangling"],
                  e["unreachable_parent"]] for n, e in warnings],
            )
        differences = [(c["name"], d) for c in verification["collections"] for d in c["differences"]]
        if differences:
            lines += ["", "Differences (a sample per collection):", ""]
            lines += _table(
                ["Collection", "Kind", "Document id", "Differing fields"],
                [[n, d["kind"], f"`{d['id']}`", ", ".join(d["fields"])] for n, d in differences],
            )
        lines += [""]

    if report is not None and report["error"]:
        lines += ["## Error", "", "```", report["error"], "```", ""]

    return "\n".join(lines)


def write_run_artifacts(
    folder: RunFolder,
    report: dict[str, Any],
    verification: dict[str, Any] | None,
    dlq_path: Path | None,
) -> None:
    """Write the final files of a run folder."""
    folder.write_json("run_report.json", report)
    if verification is not None:
        folder.write_json("verification.json", verification)
    folder.write_text("report.md", render_markdown(report, verification))
    if dlq_path is not None:
        folder.copy_in(dlq_path, "dlq_errors.jsonl")