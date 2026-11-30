import datetime as dt
import json

import pytest
import yaml

from polymorph.pipeline import EmbeddedResult, RunSummary, TableResult
from polymorph.report import (
    RunFolder,
    build_run_report,
    redact_url,
    render_markdown,
    run_status,
    snapshot_manifest,
)

NOW = dt.datetime(2026, 11, 28, 10, 15, tzinfo=dt.timezone.utc)


def make_summary():
    customers = TableResult(
        "customers", rows_read=50, created=49, updated=0, unchanged=0, seconds=0.5, rejected=1,
        embedded=(EmbeddedResult("customers.orders", "orders", 1, 120, 0, 0),),
    )
    return RunSummary("test-pipeline", "sqlite", "db", (customers,), 1.0)


# --- secrets -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("postgresql+psycopg://user:secret@h:5432/db", "postgresql+psycopg://user:***@h:5432/db"),
        ("mongodb://user@h/db", "mongodb://user@h/db"),
        ("mongodb://h:27018/db", "mongodb://h:27018/db"),
        ("sqlite:///x.db", "sqlite:///x.db"),
    ],
)
def test_redact_url_hides_the_password_only(url, expected):
    assert redact_url(url) == expected


def test_the_snapshot_hides_passwords_and_salts_but_keeps_the_structure(make_manifest, folding_spec):
    manifest = make_manifest(
        "postgresql+psycopg://user:topsecret@localhost:5433/shop",
        "mongodb://user:topsecret@localhost:27018/shop",
        collections=folding_spec,
        transforms={
            "customers": [
                {"type": "hash", "field": "email", "into": "email_hash", "salt": "very-secret-salt"}
            ]
        },
    )

    text = snapshot_manifest(manifest)
    data = yaml.safe_load(text)

    assert "topsecret" not in text
    assert "very-secret-salt" not in text
    assert data["source"]["url"] == "postgresql+psycopg://user:***@localhost:5433/shop"
    assert data["transforms"]["customers"][0]["salt"] == "***"
    assert data["collections"]["customers"]["from"] == "customers"
    assert data["collections"]["customers"]["embed"][0]["as"] == "profile"


# --- the run folder -------------------------------------------------------------------------------


def test_run_folders_are_named_by_time_and_pipeline_and_never_collide(tmp_path):
    first = RunFolder.create(tmp_path / "runs", "shop", now=NOW)
    second = RunFolder.create(tmp_path / "runs", "shop", now=NOW)
    check = RunFolder.create(tmp_path / "runs", "shop", suffix="-verify", now=NOW)

    assert first.run_id == "20261128T101500Z-shop"
    assert second.run_id == "20261128T101500Z-shop-2"
    assert check.run_id == "20261128T101500Z-shop-verify"
    assert first.path.is_dir() and second.path.is_dir() and check.path.is_dir()


def test_json_is_written_atomically_and_replaces_the_previous_version(tmp_path):
    folder = RunFolder.create(tmp_path, "shop", now=NOW)

    folder.write_json("run_report.json", {"a": 1})
    folder.write_json("run_report.json", {"a": 2})

    assert json.loads((folder.path / "run_report.json").read_text(encoding="utf-8")) == {"a": 2}
    assert [item.name for item in folder.path.iterdir()] == ["run_report.json"]


def test_copy_in_copies_an_existing_file_only(tmp_path):
    folder = RunFolder.create(tmp_path, "shop", now=NOW)
    source = tmp_path / "x.jsonl"
    source.write_text("a\n", encoding="utf-8")

    assert folder.copy_in(source, "dlq_errors.jsonl") is True
    assert (folder.path / "dlq_errors.jsonl").read_text(encoding="utf-8") == "a\n"
    assert folder.copy_in(tmp_path / "missing", "other") is False
    assert not (folder.path / "other").exists()


# --- the reports --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("rejected", "passed", "error", "expected"),
    [
        (0, True, None, "completed"),
        (3, True, None, "completed_with_rejects"),
        (3, False, None, "verification_failed"),
        (0, None, None, "completed"),
        (0, True, "boom", "failed"),
    ],
)
def test_run_status(rejected, passed, error, expected):
    assert run_status(rejected=rejected, verification_passed=passed, error=error) == expected


def test_a_run_report_has_the_documented_shape_and_no_secrets(make_manifest):
    manifest = make_manifest("sqlite:///x.db", "mongodb://u:secret@h/db")

    report = build_run_report(
        run_id="r1", manifest=manifest, status="completed_with_rejects", started_at=NOW,
        finished_at=NOW + dt.timedelta(seconds=2), summary=make_summary(), workers=4,
        dlq_entries=1, verification_state="skipped",
    )

    assert report["report_version"] == 1
    assert report["status"] == "completed_with_rejects"
    assert report["duration_seconds"] == 2.0
    assert report["target"] == {"engine": "mongodb", "database": "db"}
    assert report["settings"]["workers"] == 4
    assert report["collections"][0]["embedded"][0]["table"] == "orders"
    assert report["totals"] == {"source_rows_read": 170, "filtered": 0, "rejected_documents": 1}
    assert report["dead_letters"] == {"file": "dlq_errors.jsonl", "entries": 1}
    assert report["verification"] == {"status": "skipped"}
    assert "secret" not in json.dumps(report)


def test_a_report_that_is_still_running_has_no_end(make_manifest):
    manifest = make_manifest("sqlite:///x.db", "mongodb://h/db")
    report = build_run_report(run_id="r1", manifest=manifest, status="running", started_at=NOW)
    assert report["finished_at"] is None
    assert report["duration_seconds"] is None
    assert report["collections"] == []


def test_the_markdown_report_has_the_key_facts(make_manifest):
    manifest = make_manifest("sqlite:///x.db", "mongodb://h/db")
    report = build_run_report(
        run_id="r1", manifest=manifest, status="completed_with_rejects", started_at=NOW,
        finished_at=NOW + dt.timedelta(seconds=2), summary=make_summary(), dlq_entries=1,
        verification_state="skipped",
    )

    text = render_markdown(report, None)

    assert "# Migration report: test-pipeline" in text
    assert "**completed_with_rejects**" in text
    assert "| customers | 50 |" in text
    assert "| customers | orders | 120 |" in text
    assert "1 rejected document(s)" in text


def test_a_failed_run_report_shows_the_error(make_manifest):
    manifest = make_manifest("sqlite:///x.db", "mongodb://h/db")
    report = build_run_report(
        run_id="r1", manifest=manifest, status="failed", started_at=NOW, finished_at=NOW,
        error="customers: boom (row id=1)",
    )
    assert "customers: boom (row id=1)" in render_markdown(report, None)