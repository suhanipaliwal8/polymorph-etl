import pytest
from sqlalchemy import create_engine, text

from polymorph.audit import audit_pipeline
from polymorph.pipeline import run_pipeline

pytestmark = pytest.mark.integration  # needs MongoDB; skipped automatically if it is down

SKIP = {"on_row_error": "skip"}
QUANTITY_RULE = {
    "order_items": [
        {"type": "require", "expression": "quantity > 0", "message": "quantity must be positive"}
    ]
}
ZERO = "0" * 64


def make_sqlite(tmp_path, name, *statements):
    path = tmp_path / name
    engine = create_engine(f"sqlite:///{path.as_posix()}")
    with engine.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))
    engine.dispose()
    return f"sqlite:///{path.as_posix()}"


def run_sql(url, sql):
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text(sql))
    engine.dispose()


def snapshot(db):
    return {name: list(db[name].find().sort("_id")) for name in sorted(db.list_collection_names())}


def migrate_and_audit(manifest, **kwargs):
    run_pipeline(manifest)
    return audit_pipeline(manifest, **kwargs)


# --- a correct migration verifies ----------------------------------------------------------------


def test_a_correct_folded_migration_verifies(shop_url, mongo_target, make_manifest, folding_spec):
    target_url, _ = mongo_target
    manifest = make_manifest(shop_url, target_url, collections=folding_spec)

    report = migrate_and_audit(manifest)

    (customers,) = report.collections
    assert report.passed
    assert (customers.expected, customers.matching) == (50, 50)
    assert (customers.missing, customers.mismatched, customers.extra) == (0, 0, 0)
    assert customers.target_documents == 50
    assert customers.source_checksum == customers.target_checksum != ZERO
    assert [e.table for e in customers.embeds] == ["customer_profiles", "orders", "order_items"]
    assert all(e.unreachable == 0 for e in customers.embeds)


def test_every_table_of_a_flat_migration_verifies(shop_url, mongo_target, make_manifest):
    target_url, _ = mongo_target

    report = migrate_and_audit(make_manifest(shop_url, target_url))

    assert len(report.collections) == 4
    assert report.passed
    assert all(c.matching == c.expected > 0 for c in report.collections)


def test_a_migration_with_several_workers_verifies(
    shop_url, mongo_target, make_manifest, folding_spec
):
    target_url, _ = mongo_target
    manifest = make_manifest(
        shop_url, target_url, collections=folding_spec, settings={"workers": 4}
    )
    assert migrate_and_audit(manifest).passed


def test_rejected_documents_are_not_expected_in_the_target(
    shop_url, mongo_target, make_manifest, folding_spec
):
    target_url, _ = mongo_target
    manifest = make_manifest(
        shop_url, target_url, collections=folding_spec, transforms=QUANTITY_RULE, settings=SKIP
    )

    report = migrate_and_audit(manifest)

    (customers,) = report.collections
    assert report.passed
    assert (customers.rejected, customers.expected) == (1, 49)
    assert "quantity must be positive" in customers.reject_samples[0]


def test_verification_never_writes_to_the_target(shop_url, mongo_target, make_manifest, folding_spec):
    target_url, db = mongo_target
    manifest = make_manifest(shop_url, target_url, collections=folding_spec)
    run_pipeline(manifest)
    db.customers.delete_one({"_id": 5})  # a difference, so the audit has plenty to look at
    before = snapshot(db)

    audit_pipeline(manifest)

    assert snapshot(db) == before


# --- differences are found and named ----------------------------------------------------------------


def test_missing_changed_and_extra_documents_are_found(shop_url, mongo_target, make_manifest):
    target_url, db = mongo_target
    manifest = make_manifest(shop_url, target_url, tables=["customers"])
    run_pipeline(manifest)
    db.customers.delete_one({"_id": 5})
    db.customers.update_one({"_id": 6}, {"$set": {"name": "TAMPERED"}})
    db.customers.insert_one({"_id": 9999, "note": "extra"})

    report = audit_pipeline(manifest)

    (customers,) = report.collections
    assert not report.passed
    assert (customers.missing, customers.mismatched, customers.extra, customers.matching) == (1, 1, 1, 48)
    by_kind = {d.kind: d for d in customers.differences}
    assert by_kind["missing"].id == "5"
    assert (by_kind["mismatch"].id, by_kind["mismatch"].fields) == ("6", ("name",))
    assert by_kind["extra"].id == "9999"
    assert customers.source_checksum != customers.target_checksum
    assert "TAMPERED" not in repr(report)  # field names only, never values


def test_a_change_deep_inside_a_nested_document_names_the_top_level_field(
    shop_url, mongo_target, make_manifest, folding_spec
):
    target_url, db = mongo_target
    manifest = make_manifest(shop_url, target_url, collections=folding_spec)
    run_pipeline(manifest)
    victim = db.customers.find_one({"orders.0": {"$exists": True}})
    db.customers.update_one({"_id": victim["_id"]}, {"$set": {"orders.0.items.0.quantity": 12345}})

    (customers,) = audit_pipeline(manifest).collections

    (difference,) = customers.differences
    assert difference.kind == "mismatch"
    assert difference.fields == ("orders",)


def test_the_extras_listing_is_limited_but_the_count_is_exact(shop_url, mongo_target, make_manifest):
    target_url, db = mongo_target
    manifest = make_manifest(shop_url, target_url, tables=["customers"])
    run_pipeline(manifest)
    db.customers.insert_many([{"_id": 9001}, {"_id": 9002}, {"_id": 9003}])

    (customers,) = audit_pipeline(manifest, sample_limit=1).collections

    assert customers.extra == 3
    assert [d.id for d in customers.differences if d.kind == "extra"] == ["9001"]


def test_an_empty_target_has_everything_missing(shop_url, mongo_target, make_manifest, folding_spec):
    target_url, db = mongo_target
    manifest = make_manifest(shop_url, target_url, collections=folding_spec)

    (customers,) = audit_pipeline(manifest).collections

    assert (customers.expected, customers.missing, customers.matching) == (50, 50, 0)
    assert customers.target_documents == 0
    assert db.list_collection_names() == []  # looking did not create the collection


def test_the_checksum_follows_the_source_data(shop_url, mongo_target, make_manifest):
    target_url, _ = mongo_target
    manifest = make_manifest(shop_url, target_url, tables=["customers"])
    first = migrate_and_audit(manifest).collections[0]

    run_sql(shop_url, "UPDATE customers SET name = 'Changed Name' WHERE id = 1")
    second = audit_pipeline(manifest).collections[0]

    assert first.source_checksum != second.source_checksum
    assert second.mismatched == 1


def test_composite_keys_are_verified_and_listed(tmp_path, mongo_target, make_manifest):
    target_url, db = mongo_target
    url = make_sqlite(
        tmp_path,
        "enrol.db",
        "CREATE TABLE enrollment (student_id INTEGER, course_id INTEGER, grade TEXT, "
        "PRIMARY KEY (student_id, course_id))",
        "INSERT INTO enrollment VALUES (1, 1, 'A'), (1, 2, 'B'), (2, 1, 'C')",
    )
    manifest = make_manifest(url, target_url)
    assert migrate_and_audit(manifest).passed

    db.enrollment.delete_one({"_id": {"student_id": 1, "course_id": 2}})
    db.enrollment.insert_one({"_id": {"student_id": 9, "course_id": 9}})
    (enrollment,) = audit_pipeline(manifest).collections

    ids = {d.kind: d.id for d in enrollment.differences}
    assert ids == {
        "missing": '{"student_id": 1, "course_id": 2}',
        "extra": '{"student_id": 9, "course_id": 9}',
    }