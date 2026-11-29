import threading
import time
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from typer.testing import CliRunner

import polymorph.pipeline as pipeline
from polymorph.checkpoint import CheckpointStore, checkpoint_path
from polymorph.cli import app
from polymorph.dlq import read_entries
from polymorph.mongo_loader import LoadError
from polymorph.pipeline import PipelineError, run_pipeline

pytestmark = pytest.mark.integration  # needs MongoDB; skipped automatically if it is down

EXAMPLE = (
    Path(__file__).resolve().parent.parent / "examples" / "pipelines" / "postgres-to-mongo.yaml"
)
ITEM_5_OWNER = (
    "SELECT o.customer_id FROM order_items i JOIN orders o ON o.id = i.order_id WHERE i.id = 5"
)
QUANTITY_RULE = {
    "order_items": [
        {"type": "require", "expression": "quantity > 0", "message": "quantity must be positive"}
    ]
}
SKIP = {"on_row_error": "skip"}
# batch_size is 7 in these tests: 50 customers make 8 batches (ids 1-7, 8-14, ... 50).


class SimulatedCrash(Exception):
    pass


def crash_at(stage, collection, number):
    def hook(event_stage, event_collection, event_number):
        if (event_stage, event_collection, event_number) == (stage, collection, number):
            raise SimulatedCrash(f"{stage} {collection} batch {number}")

    return hook


def scalar(url, sql):
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            return conn.execute(text(sql)).scalar_one()
    finally:
        engine.dispose()


def saved_state(state_dir, pipeline_name="test-pipeline"):
    with CheckpointStore(checkpoint_path(state_dir, pipeline_name)) as store:
        return store.load()


def snapshot(db):
    return {name: list(db[name].find().sort("_id")) for name in sorted(db.list_collection_names())}


def comparable(summary):
    return [
        (
            t.table, t.rows_read, t.filtered, t.rejected, t.created, t.updated,
            t.unchanged, t.rejection_samples, t.embedded,
        )
        for t in summary.tables
    ]


def compare_worker_counts(db, build_manifest):
    results = {}
    for workers in (1, 4):
        db.client.drop_database(db.name)
        summary = run_pipeline(build_manifest(workers))
        results[workers] = (snapshot(db), comparable(summary))
    assert results[1][0]  # something was migrated
    assert results[1][0] == results[4][0]
    assert results[1][1] == results[4][1]


# --- the same result for any number of workers -------------------------------------------------


def test_a_flat_run_gives_identical_documents_and_counts_for_any_worker_count(
    shop_url, mongo_target, make_manifest, masking_rules
):
    target_url, db = mongo_target
    compare_worker_counts(
        db,
        lambda workers: make_manifest(
            shop_url, target_url, transforms=masking_rules, settings={**SKIP, "workers": workers}
        ),
    )


def test_a_folded_run_gives_identical_documents_and_counts_for_any_worker_count(
    shop_url, mongo_target, make_manifest, folding_spec
):
    target_url, db = mongo_target
    compare_worker_counts(
        db,
        lambda workers: make_manifest(
            shop_url,
            target_url,
            collections=folding_spec,
            transforms=QUANTITY_RULE,
            settings={**SKIP, "workers": workers},
        ),
    )


# --- ordering and backpressure ---------------------------------------------------------------------


def test_the_checkpoint_never_runs_ahead_of_the_writes(
    shop_url, mongo_target, make_manifest, monkeypatch, tmp_path
):
    target_url, db = mongo_target
    real_write = pipeline.write_documents

    def uneven_write(collection, documents):
        first = documents[0]["_id"] if documents else 0
        time.sleep(max(0.0, 0.25 - first * 0.01))  # early batches are slow, later ones fast
        return real_write(collection, documents)

    saved = []
    real_save = CheckpointStore.save_progress

    def checking_save(self, name, fingerprint, cursor, progress, dlq_offset=0):
        upto = cursor[0]
        # The invariant: everything up to the checkpoint is already in MongoDB.
        assert db.customers.count_documents({"_id": {"$lte": upto}}) == upto
        saved.append(upto)
        return real_save(self, name, fingerprint, cursor, progress, dlq_offset)

    monkeypatch.setattr(pipeline, "write_documents", uneven_write)
    monkeypatch.setattr(CheckpointStore, "save_progress", checking_save)
    manifest = make_manifest(
        shop_url, target_url, tables=["customers"], settings={"workers": 4}
    )

    run_pipeline(manifest, state_dir=tmp_path / "state")

    # Batches finish out of order, yet checkpoints advance one batch at a time.
    assert saved == [7, 14, 21, 28, 35, 42, 49, 50]


def test_no_more_writers_than_workers_run_at_once(
    shop_url, mongo_target, make_manifest, monkeypatch
):
    target_url, _ = mongo_target
    real_write = pipeline.write_documents
    lock = threading.Lock()
    state = {"active": 0, "peak": 0}

    def counting_write(collection, documents):
        with lock:
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
        try:
            time.sleep(0.05)
            return real_write(collection, documents)
        finally:
            with lock:
                state["active"] -= 1

    monkeypatch.setattr(pipeline, "write_documents", counting_write)
    manifest = make_manifest(shop_url, target_url, tables=["customers"], settings={"workers": 3})

    run_pipeline(manifest)

    assert 2 <= state["peak"] <= 3  # parallel, but never beyond the pool


def test_the_reader_never_gets_more_than_the_window_ahead(
    shop_url, mongo_target, make_manifest, monkeypatch, tmp_path
):
    target_url, _ = mongo_target
    workers, window = 2, 4  # window = 2 * workers
    real_write = pipeline.write_documents
    real_extract = pipeline.extract_batches
    real_save = CheckpointStore.save_progress
    counts = {"read": 0, "committed": 0, "worst": 0}

    def slow_write(collection, documents):
        time.sleep(0.03)
        return real_write(collection, documents)

    def counting_extract(*args, **kwargs):
        for batch in real_extract(*args, **kwargs):
            counts["read"] += 1  # runs in the main thread, like the commits
            counts["worst"] = max(counts["worst"], counts["read"] - counts["committed"])
            yield batch

    def counting_save(self, *args, **kwargs):
        counts["committed"] += 1
        return real_save(self, *args, **kwargs)

    monkeypatch.setattr(pipeline, "write_documents", slow_write)
    monkeypatch.setattr(pipeline, "extract_batches", counting_extract)
    monkeypatch.setattr(CheckpointStore, "save_progress", counting_save)
    manifest = make_manifest(
        shop_url, target_url, tables=["customers"], settings={"workers": workers}
    )

    run_pipeline(manifest, state_dir=tmp_path / "state")

    assert 2 <= counts["worst"] <= window


# --- failures ----------------------------------------------------------------------------------------


def test_under_fail_the_first_rejected_row_in_order_stops_the_run(
    shop_url, mongo_target, make_manifest, masking_rules, tmp_path
):
    target_url, db = mongo_target
    dlq = tmp_path / "dlq.jsonl"
    # Poison customers 13, 27 and 41 sit in batches 2, 4 and 6: only the first one counts.
    manifest = make_manifest(shop_url, target_url, transforms=masking_rules, settings={"workers": 4})

    with pytest.raises(PipelineError, match="id=13"):
        run_pipeline(manifest, dlq_path=dlq)

    assert [e["cause"]["key"] for e in read_entries(dlq)] == [{"id": 13}]
    assert db.customers.count_documents({"_id": {"$lte": 7}}) == 7  # batch 1 was committed
    assert db.customers.count_documents({"_id": {"$gte": 8, "$lte": 14}}) == 0  # never written


def test_an_error_in_one_batch_stops_the_run_and_keeps_the_earlier_progress(
    shop_url, mongo_target, make_manifest, monkeypatch, tmp_path
):
    target_url, db = mongo_target
    real_write = pipeline.write_documents

    def failing_write(collection, documents):
        if documents and documents[0]["_id"] == 15:  # the third batch
            raise LoadError("simulated write failure")
        return real_write(collection, documents)

    monkeypatch.setattr(pipeline, "write_documents", failing_write)
    state = tmp_path / "state"
    manifest = make_manifest(shop_url, target_url, tables=["customers"], settings={"workers": 4})

    with pytest.raises(LoadError, match="simulated"):
        run_pipeline(manifest, state_dir=state)

    saved = saved_state(state)["customers"]
    assert saved.cursor == (14,)  # batches 1 and 2 were committed, in order
    assert db.customers.count_documents({"_id": {"$gte": 15, "$lte": 21}}) == 0


# --- crash safety with several workers ---------------------------------------------------------------


def test_a_crash_with_several_workers_resumes_exactly(
    shop_url, mongo_target, make_manifest, tmp_path
):
    target_url, db = mongo_target
    state = tmp_path / "state"
    manifest = make_manifest(shop_url, target_url, tables=["customers"], settings={"workers": 4})

    with pytest.raises(SimulatedCrash):
        run_pipeline(manifest, state_dir=state, on_batch=crash_at("checkpointed", "customers", 3))

    assert saved_state(state)["customers"].cursor == (21,)
    # Other workers may already have written more than the checkpoint admits.
    assert db.customers.count_documents({}) >= 21

    result = run_pipeline(manifest, state_dir=state).tables[0]

    assert db.customers.count_documents({}) == 50
    assert result.rows_read == 50
    assert result.created + result.updated + result.unchanged == 50
    assert result.updated == 0


def test_dead_letters_stay_exact_when_a_crash_happens_with_several_workers(
    shop_url, mongo_target, make_manifest, folding_spec, tmp_path
):
    target_url, _ = mongo_target
    state, dlq = tmp_path / "state", tmp_path / "dlq.jsonl"
    manifest = make_manifest(
        shop_url,
        target_url,
        collections=folding_spec,
        transforms=QUANTITY_RULE,
        settings={**SKIP, "workers": 4},
    )
    owners_batch = (scalar(shop_url, ITEM_5_OWNER) - 1) // 7 + 1

    with pytest.raises(SimulatedCrash):
        run_pipeline(
            manifest, state_dir=state, dlq_path=dlq,
            on_batch=crash_at("written", "customers", owners_batch),
        )
    assert len(list(read_entries(dlq))) == 1  # on disk, but not yet checkpointed

    summary = run_pipeline(manifest, state_dir=state, dlq_path=dlq)

    assert len(list(read_entries(dlq))) == 1  # not duplicated
    assert summary.rejected == 1


# --- the command line ----------------------------------------------------------------------------------


def test_cli_run_accepts_workers_and_says_so(shop_url, mongo_target):
    target_url, _ = mongo_target

    result = CliRunner().invoke(
        app,
        ["run", str(EXAMPLE), "--workers", "4", "--no-checkpoint"],
        env={"SOURCE_URL": shop_url, "TARGET_URL": target_url},
    )

    assert result.exit_code == 0
    assert "4 workers" in result.output
    assert "rows/s" in result.output


@pytest.mark.parametrize("workers", ["0", "17"])
def test_cli_rejects_workers_outside_the_range(workers):
    result = CliRunner().invoke(app, ["run", str(EXAMPLE), "--workers", workers])
    assert result.exit_code == 2