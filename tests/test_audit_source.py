import pytest
from sqlalchemy import create_engine, text

from polymorph.audit import audit_pipeline, embed_audits
from polymorph.extractor import extract_batches
from polymorph.inspector import create_source_engine
from polymorph.pipeline import (
    PipelineError,
    make_counters,
    plan_collection,
    prefetch_children,
    process_document,
)


def make_sqlite(tmp_path, name, *statements):
    path = tmp_path / name
    engine = create_engine(f"sqlite:///{path.as_posix()}")
    with engine.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))
    engine.dispose()
    return f"sqlite:///{path.as_posix()}"


def embed_audits_for(url, manifest, collection):
    engine = create_source_engine(url)
    try:
        plan = plan_collection(engine, collection, manifest)
        counters = make_counters(plan)
        for batch in extract_batches(engine, plan.root.name, batch_size=7):
            groups = {}
            prefetch_children(engine, plan.embeds, batch.rows, groups)
            for row in batch.rows:
                process_document(plan, row, groups, counters)
        return embed_audits(engine, plan, counters)
    finally:
        engine.dispose()


def test_a_clean_schema_has_no_unreachable_rows(shop_url, make_manifest, folding_spec):
    audits = embed_audits_for(shop_url, make_manifest(shop_url, collections=folding_spec), "customers")

    assert [a.table for a in audits] == ["customer_profiles", "orders", "order_items"]
    assert all(a.unreachable == 0 and a.null_fk == 0 and a.dangling == 0 for a in audits)
    assert all(a.table_rows == a.consumed for a in audits)


def test_unreachable_rows_are_broken_down_by_cause(tmp_path, make_manifest):
    url = make_sqlite(
        tmp_path,
        "legacy.db",
        "CREATE TABLE customer (id INTEGER PRIMARY KEY)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)",
        "CREATE TABLE item (id INTEGER PRIMARY KEY, order_id INTEGER)",
        "INSERT INTO customer VALUES (1), (2)",
        # order 3 has no customer (NULL), order 4 points to customer 99 that does not exist
        "INSERT INTO orders VALUES (1, 1), (2, 2), (3, NULL), (4, 99)",
        # items 1, 2: reachable. item 3 and 4: their orders exist but are unreachable. item 5: NULL
        "INSERT INTO item VALUES (1, 1), (2, 1), (3, 3), (4, 4), (5, NULL)",
    )
    collections = {
        "customers": {
            "from": "customer",
            "embed": [
                {
                    "table": "orders",
                    "as": "orders",
                    "relation": "many",
                    "join": {"customer_id": "id"},
                    "embed": [
                        {"table": "item", "as": "items", "relation": "many", "join": {"order_id": "id"}}
                    ],
                }
            ],
        }
    }

    orders, items = embed_audits_for(url, make_manifest(url, collections=collections), "customers")

    assert (orders.table_rows, orders.consumed, orders.null_fk, orders.dangling) == (4, 2, 1, 1)
    assert (orders.unreachable, orders.via_unreachable_parent) == (2, 0)
    assert (items.table_rows, items.consumed, items.null_fk, items.dangling) == (5, 2, 1, 0)
    assert (items.unreachable, items.via_unreachable_parent) == (3, 2)


def test_a_self_referencing_table_can_be_reconciled(tmp_path, make_manifest):
    url = make_sqlite(
        tmp_path,
        "staff.db",
        "CREATE TABLE employee (id INTEGER PRIMARY KEY, manager_id INTEGER, name TEXT)",
        "INSERT INTO employee VALUES (1, NULL, 'boss'), (2, 1, 'a'), (3, 1, 'b'), (4, 99, 'lost')",
    )
    collections = {
        "managers": {
            "from": "employee",
            "embed": [
                {"table": "employee", "as": "reports", "relation": "many", "join": {"manager_id": "id"}}
            ],
        }
    }

    (reports,) = embed_audits_for(url, make_manifest(url, collections=collections), "managers")

    assert reports.table_rows == 4
    assert reports.consumed == 2  # employees 2 and 3 report to an existing employee (1)
    assert (reports.null_fk, reports.dangling) == (1, 1)  # the boss, and the one with manager 99


def test_the_audit_refuses_sql_to_sql_before_connecting(shop_url, make_manifest):
    manifest = make_manifest(
        shop_url, "mysql+pymysql://u:p@localhost:3307/db", mode="sql-to-sql"
    )
    with pytest.raises(PipelineError, match="not available yet"):
        audit_pipeline(manifest)