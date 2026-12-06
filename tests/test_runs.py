import json
from pathlib import Path

import pytest
# from pymongo import MongoClient
from sqlalchemy import create_engine, text
from typer.testing import CliRunner

from polymorph.cli import app
# from tests.conftest import MONGO_BASE_URL  # noqa: F401  (documents where the test MongoDB lives)

pytestmark = pytest.mark.integration  # needs MongoDB; skipped automatically if it is down

EXAMPLES = Path(__file__).resolve().parent.parent / "examples" / "pipelines"
FOLDED = EXAMPLES / "postgres-to-mongo-folded.yaml"
FLAT = EXAMPLES / "postgres-to-mongo.yaml"
MASKED = EXAMPLES / "postgres-to-mongo-masked.yaml"

runner = CliRunner()


def env(shop_url, target_url):
    return {"SOURCE_URL": shop_url, "TARGET_URL": target_url, "HASH_SALT": "unit-test-salt"}


def run_folders(suffix=None):
    folders = sorted(Path("runs").iterdir()) if Path("runs").exists() else []
    if suffix is None:
        return [f for f in folders if "-verify" not in f.name]
    # "in", not endswith: a same-second collision names the folder "...-verify-2".
    return [f for f in folders if suffix in f.name]


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def make_sqlite(tmp_path, name, *statements):
    path = tmp_path / name
    engine = create_engine(f"sqlite:///{path.as_posix()}")
    with engine.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))
    engine.dispose()
    return f"sqlite:///{path.as_posix()}"


# --- the run folder ---------------------------------------------------------------------------------


def test_a_run_writes_a_run_folder_with_every_artifact(shop_url, mongo_target):
    target_url, _ = mongo_target

    result = runner.invoke(app, ["run", str(FOLDED)], env=env(shop_url, target_url))

    assert result.exit_code == 3  # item 5 is a poison record
    assert "Verification PASSED" in result.output
    (folder,) = run_folders()
    assert sorted(item.name for item in folder.iterdir()) == [
        "dlq_errors.jsonl", "manifest.snapshot.yaml", "report.md", "run_report.json",
        "verification.json",
    ]
    report = read_json(folder / "run_report.json")
    assert report["status"] == "completed_with_rejects"
    assert report["pipeline"] == "shop-folded"
    assert report["dead_letters"] == {"file": "dlq_errors.jsonl", "entries": 1}
    assert report["verification"]["status"] == "passed"
    (customers,) = report["collections"]
    assert (customers["documents_read"], customers["rejected"]) == (50, 1)
    assert [e["table"] for e in customers["embedded"]] == [
        "customer_profiles", "orders", "order_items",
    ]
    verification = read_json(folder / "verification.json")
    assert verification["status"] == "passed"
    assert verification["totals"]["documents_expected"] == 49
    assert "# Migration report: shop-folded" in (folder / "report.md").read_text(encoding="utf-8")


def test_verification_and_the_report_can_be_switched_off(shop_url, mongo_target):
    target_url, _ = mongo_target

    result = runner.invoke(
        app, ["run", str(FLAT), "--no-verify", "--no-report"], env=env(shop_url, target_url)
    )

    assert result.exit_code == 0
    assert "Verif" not in result.output
    assert not Path("runs").exists()


def test_a_failed_run_still_writes_a_report(shop_url, mongo_target, tmp_path):
    target_url, _ = mongo_target
    strict_manifest = tmp_path / "strict.yaml"
    strict_manifest.write_text(
        MASKED.read_text(encoding="utf-8").replace("on_row_error: skip", "on_row_error: fail"),
        encoding="utf-8",
    )

    result = runner.invoke(app, ["run", str(strict_manifest)], env=env(shop_url, target_url))

    assert result.exit_code == 1
    (folder,) = run_folders()
    report = read_json(folder / "run_report.json")
    assert report["status"] == "failed"
    assert "id=13" in report["error"]
    assert report["verification"]["status"] == "not run"
    assert len((folder / "dlq_errors.jsonl").read_text(encoding="utf-8").splitlines()) == 1


# --- verify ------------------------------------------------------------------------------------------------


def test_verify_passes_after_a_run_and_fails_after_tampering(shop_url, mongo_target):
    target_url, db = mongo_target
    environment = env(shop_url, target_url)
    runner.invoke(app, ["run", str(FLAT), "--no-report", "--no-verify"], env=environment)

    passed = runner.invoke(app, ["verify", str(FLAT)], env=environment)
    assert passed.exit_code == 0
    assert "Verification PASSED" in passed.output

    db.customers.delete_one({"_id": 5})
    db.customers.update_one({"_id": 6}, {"$set": {"name": "TAMPERED"}})
    db.customers.insert_one({"_id": 9999})
    before = {f.name for f in run_folders("-verify")}
    failed = runner.invoke(app, ["verify", str(FLAT)], env=environment)
    (new_name,) = {f.name for f in run_folders("-verify")} - before

    assert failed.exit_code == 3
    assert "Verification FAILED: 1 missing, 1 mismatched, 1 extra" in failed.output
    assert "mismatch id=6 fields: name" in failed.output
    folder = Path("runs") / new_name
    text_of_report = (folder / "verification.json").read_text(encoding="utf-8")
    assert "TAMPERED" not in text_of_report
    verification = json.loads(text_of_report)
    assert verification["status"] == "failed"
    assert (verification["totals"]["missing"], verification["totals"]["extra"]) == (1, 1)
    assert (folder / "report.md").exists()
    assert (folder / "manifest.snapshot.yaml").exists()


def test_verify_before_migrating_reports_everything_missing(shop_url, mongo_target):
    target_url, _ = mongo_target

    result = runner.invoke(app, ["verify", str(FOLDED)], env=env(shop_url, target_url))

    assert result.exit_code == 3
    assert "Verification FAILED" in result.output


def test_strict_turns_unreachable_rows_into_a_failure(tmp_path, mongo_target):
    target_url, _ = mongo_target
    url = make_sqlite(
        tmp_path,
        "legacy.db",
        "CREATE TABLE customer (id INTEGER PRIMARY KEY)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)",
        "INSERT INTO customer VALUES (1), (2)",
        "INSERT INTO orders VALUES (1, 1), (2, NULL)",
    )
    manifest_file = tmp_path / "legacy.yaml"
    manifest_file.write_text(
        "version: 1\n"
        "name: legacy\n"
        "mode: sql-to-nosql\n"
        "source:\n  url: ${SOURCE_URL}\n"
        "target:\n  url: ${TARGET_URL}\n"
        "collections:\n"
        "  customers:\n"
        "    from: customer\n"
        "    embed:\n"
        "      - table: orders\n"
        "        as: orders\n"
        "        relation: many\n"
        "        join: {customer_id: id}\n",
        encoding="utf-8",
    )
    environment = env(url, target_url)

    lenient = runner.invoke(app, ["run", str(manifest_file), "--no-report"], env=environment)
    strict = runner.invoke(
        app, ["run", str(manifest_file), "--no-report", "--strict"], env=environment
    )

    assert lenient.exit_code == 0
    assert "in no document" in lenient.output
    assert strict.exit_code == 3
    assert "Verification FAILED" in strict.output


# --- dry run -------------------------------------------------------------------------------------------------


def test_a_dry_run_writes_nothing_anywhere(shop_url, mongo_target):
    target_url, db = mongo_target

    result = runner.invoke(app, ["run", str(FOLDED), "--dry-run"], env=env(shop_url, target_url))

    assert result.exit_code == 3  # one row would be rejected
    assert "Dry run" in result.output
    assert "Would create 49, update 0" in result.output
    assert "Nothing was written" in result.output
    assert db.list_collection_names() == []
    assert not Path("runs").exists()
    assert not Path(".polymorph").exists()


def test_a_dry_run_after_a_migration_leaves_everything_unchanged(shop_url, mongo_target):
    target_url, _ = mongo_target
    environment = env(shop_url, target_url)
    runner.invoke(app, ["run", str(FOLDED), "--no-report", "--no-verify"], env=environment)

    result = runner.invoke(app, ["run", str(FOLDED), "--dry-run"], env=environment)

    assert "Would create 0, update 0 and leave 49" in result.output


def test_a_dry_run_reports_what_a_run_would_update_and_keep(shop_url, mongo_target):
    target_url, db = mongo_target
    environment = env(shop_url, target_url)
    runner.invoke(app, ["run", str(FOLDED), "--no-report", "--no-verify"], env=environment)
    db.customers.update_one({"_id": 21}, {"$set": {"name": "TAMPERED"}})
    db.customers.insert_one({"_id": 9999})

    result = runner.invoke(app, ["run", str(FOLDED), "--dry-run"], env=environment)

    assert "Would create 0, update 1 and leave 48" in result.output
    assert "not produced by this pipeline" in result.output
    assert db.customers.find_one({"_id": 21})["name"] == "TAMPERED"  # untouched