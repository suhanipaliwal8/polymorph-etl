import pytest
import json
from pathlib import Path

from typer.testing import CliRunner

from polymorph import __version__
from polymorph.cli import app
from polymorph.manifest import load_manifest
from polymorph.checkpoint import CheckpointStore, Progress, checkpoint_path
from polymorph.dlq import Rejection, dead_letter_path, format_entry

runner = CliRunner()

EXAMPLE = (
    Path(__file__).resolve().parent.parent
    / "examples"
    / "pipelines"
    / "postgres-to-mongo.yaml"
)
MASKED = EXAMPLE.with_name("postgres-to-mongo-masked.yaml")
FOLDED = EXAMPLE.with_name("postgres-to-mongo-folded.yaml")


def preview_env(shop_url):
    return {
        "SOURCE_URL": shop_url,
        "TARGET_URL": "mongodb://localhost:27018/shop",
        "HASH_SALT": "unit-test-salt",
    }


def test_version_flag():
    result = runner.invoke(app, ["--version"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_validate_prints_summary_without_secrets(monkeypatch):
    monkeypatch.setenv("SOURCE_URL", "postgresql+psycopg://user:secret@localhost:5433/shop")
    monkeypatch.setenv("TARGET_URL", "mongodb://localhost:27018/shop")

    result = runner.invoke(app, ["validate", str(EXAMPLE)])

    assert result.exit_code == 0
    assert "shop-to-mongo" in result.output
    assert "postgresql" in result.output
    assert "secret" not in result.output


def test_validate_exits_with_code_1_when_env_is_missing(monkeypatch):
    monkeypatch.delenv("SOURCE_URL", raising=False)
    monkeypatch.delenv("TARGET_URL", raising=False)

    result = runner.invoke(app, ["validate", str(EXAMPLE)])

    assert result.exit_code == 1
    assert "SOURCE_URL" in result.output

def test_validate_reports_table_count(monkeypatch):
    monkeypatch.setenv("SOURCE_URL", "postgresql+psycopg://user:secret@localhost:5433/shop")
    monkeypatch.setenv("TARGET_URL", "mongodb://localhost:27018/shop")

    result = runner.invoke(app, ["validate", str(EXAMPLE)])

    assert result.exit_code == 0
    assert "tables: 4" in result.output


def test_inspect_prints_the_schema(shop_url):
    result = runner.invoke(app, ["inspect", shop_url, "--no-counts"])
    assert result.exit_code == 0
    assert "customers" in result.output
    assert "order_items" in result.output


def test_inspect_reads_the_url_from_the_environment(shop_url):
    result = runner.invoke(app, ["inspect", "--no-counts"], env={"SOURCE_URL": shop_url})
    assert result.exit_code == 0
    assert "Engine:   sqlite" in result.output


def test_inspect_generates_a_valid_manifest(shop_url, tmp_path):
    out = tmp_path / "draft.yaml"

    result = runner.invoke(
        app,
        ["inspect", shop_url, "--generate-manifest", str(out), "--mode", "sql-to-sql"],
    )

    assert result.exit_code == 0
    env = {"SOURCE_URL": shop_url, "TARGET_URL": "mysql+pymysql://u:p@h/db"}
    assert load_manifest(out, env=env).name == "shop-db-migration"


def test_generate_manifest_requires_a_mode(shop_url, tmp_path):
    out = tmp_path / "draft.yaml"
    result = runner.invoke(app, ["inspect", shop_url, "--generate-manifest", str(out)])
    assert result.exit_code == 2
    assert not out.exists()


def test_generate_manifest_refuses_to_overwrite(shop_url, tmp_path):
    out = tmp_path / "draft.yaml"
    out.write_text("keep me", encoding="utf-8")

    result = runner.invoke(
        app,
        ["inspect", shop_url, "--generate-manifest", str(out), "--mode", "sql-to-sql"],
    )

    assert result.exit_code == 1
    assert out.read_text(encoding="utf-8") == "keep me"


def test_force_overwrites_an_existing_manifest(shop_url, tmp_path):
    out = tmp_path / "draft.yaml"
    out.write_text("old", encoding="utf-8")

    result = runner.invoke(
        app,
        [
            "inspect", shop_url,
            "--generate-manifest", str(out),
            "--mode", "sql-to-sql",
            "--force",
        ],
    )

    assert result.exit_code == 0
    assert "version: 1" in out.read_text(encoding="utf-8")


def test_inspect_fails_with_exit_code_1_for_a_non_sql_url():
    result = runner.invoke(app, ["inspect", "mongodb://localhost:27018/shop"])
    assert result.exit_code == 1
    assert "SQL" in result.output

def test_preview_prints_rows_as_json_lines(shop_url):
    result = runner.invoke(
        app, ["preview", "customers", "--limit", "3"], env={"SOURCE_URL": shop_url}
    )
    assert result.exit_code == 0
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert [json.loads(line)["id"] for line in lines] == [1, 2, 3]


def test_preview_stops_at_the_limit_across_batches(shop_url):
    result = runner.invoke(
        app,
        ["preview", "customers", "--limit", "5", "--batch-size", "2"],
        env={"SOURCE_URL": shop_url},
    )
    assert result.exit_code == 0
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert [json.loads(line)["id"] for line in lines] == [1, 2, 3, 4, 5]


def test_preview_unknown_table_exits_with_code_1(shop_url):
    result = runner.invoke(app, ["preview", "nope"], env={"SOURCE_URL": shop_url})
    assert result.exit_code == 1
    assert "not found" in result.output


def test_preview_requires_a_source_url(monkeypatch):
    monkeypatch.delenv("SOURCE_URL", raising=False)
    result = runner.invoke(app, ["preview", "customers"])
    assert result.exit_code == 2

def test_run_requires_environment_variables(monkeypatch):
    monkeypatch.delenv("SOURCE_URL", raising=False)
    monkeypatch.delenv("TARGET_URL", raising=False)

    result = runner.invoke(app, ["run", str(EXAMPLE)])

    assert result.exit_code == 1
    assert "SOURCE_URL" in result.output


def test_run_rejects_sql_to_sql_until_it_is_implemented(monkeypatch):
    monkeypatch.setenv("SOURCE_URL", "postgresql+psycopg://user:secret@localhost:5433/shop")
    monkeypatch.setenv("TARGET_URL", "mysql+pymysql://user:secret@localhost:3307/shop")

    result = runner.invoke(app, ["run", str(EXAMPLE.with_name("postgres-to-mysql.yaml"))])

    assert result.exit_code == 1
    assert "not available yet" in result.output
    assert "secret" not in result.output

def test_validate_counts_transform_rules(monkeypatch):
    for name, value in preview_env("postgresql+psycopg://user:secret@localhost:5433/shop").items():
        monkeypatch.setenv(name, value)

    result = runner.invoke(app, ["validate", str(MASKED)])

    assert result.exit_code == 0
    assert "rules:  10" in result.output


def test_preview_with_a_manifest_shows_the_documents_mongodb_would_receive(shop_url):
    result = runner.invoke(
        app,
        ["preview", "orders", "--manifest", str(MASKED), "--limit", "2"],
        env=preview_env(shop_url),
    )

    assert result.exit_code == 0
    docs = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert len(docs) == 2
    assert all("$numberDecimal" in doc["total_with_tax"] for doc in docs)
    assert all("id" not in doc for doc in docs)


def test_preview_with_a_manifest_skips_rejected_rows_and_says_why(shop_url):
    result = runner.invoke(
        app,
        ["preview", "customers", "--manifest", str(MASKED), "--limit", "100"],
        env=preview_env(shop_url),
    )

    assert result.exit_code == 0
    docs = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert len(docs) == 47
    assert "***" in docs[0]["email"]
    assert "customer email is required" in result.output

def test_validate_reports_collections(monkeypatch):
    env = preview_env("postgresql+psycopg://user:secret@localhost:5433/shop")
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    result = runner.invoke(app, ["validate", str(FOLDED)])

    assert result.exit_code == 0
    assert "collections: 1" in result.output
    assert "secret" not in result.output


def test_preview_shows_a_folded_document(shop_url):
    result = runner.invoke(
        app,
        ["preview", "customers", "--manifest", str(FOLDED), "--limit", "50"],
        env=preview_env(shop_url),
    )

    assert result.exit_code == 0
    docs = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    with_orders = [doc for doc in docs if doc["orders"]]
    assert with_orders
    order = with_orders[0]["orders"][0]
    assert "customer_id" not in order
    assert "$numberDecimal" in order["items"][0]["unit_price"]
    assert order["item_count"] == len(order["items"])
    # Item 5 has a negative quantity: exactly one document is rejected.
    assert len(docs) == 49
    assert "quantity must be positive" in result.output

STATUS_ENV = {
    "SOURCE_URL": "postgresql+psycopg://user:secret@localhost:5433/shop",
    "TARGET_URL": "mongodb://localhost:27018/shop",
}


def test_fresh_and_no_checkpoint_cannot_be_combined():
    result = runner.invoke(app, ["run", str(EXAMPLE), "--fresh", "--no-checkpoint"])
    assert result.exit_code == 2


@pytest.mark.parametrize("spec", ["later:3", "written:0", "written", "written:x"])
def test_crash_at_must_be_a_stage_and_a_positive_number(spec):
    result = runner.invoke(app, ["run", str(EXAMPLE), "--crash-at", spec])
    assert result.exit_code == 2


def test_status_without_saved_progress(tmp_path):
    result = runner.invoke(
        app, ["status", str(EXAMPLE), "--state-dir", str(tmp_path / "state")], env=STATUS_ENV
    )
    assert result.exit_code == 0
    assert "no saved progress" in result.output
    assert not (tmp_path / "state").exists()  # status never creates files


def test_status_lists_the_saved_collections(tmp_path):
    state = tmp_path / "state"
    with CheckpointStore(checkpoint_path(state, "shop-to-mongo")) as store:
        store.save_progress("customers", "fp", (14,), Progress(rows_read=14))
        store.mark_done("orders", "fp", Progress(rows_read=410))

    result = runner.invoke(
        app, ["status", str(EXAMPLE), "--state-dir", str(state)], env=STATUS_ENV
    )

    assert result.exit_code == 0
    assert "customers" in result.output
    assert "in progress" in result.output
    assert "completed" in result.output
    assert "410" in result.output
    assert "secret" not in result.output

def write_dead_letters(path, count=2):
    cause = Rejection(
        stage="transform",
        table="order_items",
        key={"id": 5},
        reason="quantity must be positive",
        message="order_items: quantity must be positive (row id=5)",
    )
    lines = [
        format_entry("shop-to-mongo", "customers", "customers", {"id": 17 + i}, cause)
        for i in range(count)
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_dlq_command_summarises_the_file(tmp_path):
    state = tmp_path / "state"
    write_dead_letters(dead_letter_path(state, "shop-to-mongo"))

    result = runner.invoke(
        app, ["dlq", str(EXAMPLE), "--state-dir", str(state)], env=STATUS_ENV
    )

    assert result.exit_code == 0
    assert "2 entries" in result.output
    assert "order_items" in result.output
    assert "quantity must be positive" in result.output
    assert "customers id=17 <- order_items id=5" in result.output


def test_dlq_command_on_an_empty_file(tmp_path):
    path = tmp_path / "empty.jsonl"
    path.write_bytes(b"")

    result = runner.invoke(app, ["dlq", str(EXAMPLE), "--file", str(path)], env=STATUS_ENV)

    assert result.exit_code == 0
    assert "No rejected rows" in result.output


def test_dlq_command_without_a_file_fails_politely(tmp_path):
    result = runner.invoke(
        app, ["dlq", str(EXAMPLE), "--state-dir", str(tmp_path / "state")], env=STATUS_ENV
    )
    assert result.exit_code == 1
    assert "No dead-letter file" in result.output


def test_status_mentions_the_dead_letter_file(tmp_path):
    state = tmp_path / "state"
    write_dead_letters(dead_letter_path(state, "shop-to-mongo"), count=3)

    result = runner.invoke(
        app, ["status", str(EXAMPLE), "--state-dir", str(state)], env=STATUS_ENV
    )

    assert result.exit_code == 0
    assert "no saved progress" in result.output
    assert "3 entries" in result.output

def test_dry_run_cannot_be_combined_with_fresh_or_crash_at():
    for flags in (["--fresh"], ["--crash-at", "written:1"]):
        result = runner.invoke(app, ["run", str(EXAMPLE), "--dry-run", *flags])
        assert result.exit_code == 2


def test_verify_requires_environment_variables(monkeypatch):
    monkeypatch.delenv("SOURCE_URL", raising=False)
    monkeypatch.delenv("TARGET_URL", raising=False)

    result = runner.invoke(app, ["verify", str(EXAMPLE)])

    assert result.exit_code == 1
    assert "SOURCE_URL" in result.output