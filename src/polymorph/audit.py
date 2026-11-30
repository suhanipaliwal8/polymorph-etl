"""Verification: compare what the pipeline would write with what the target holds."""

from __future__ import annotations

import sqlite3
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pymongo.errors import PyMongoError
from sqlalchemy import and_, func, literal, or_, select, table
from sqlalchemy.exc import DBAPIError

from polymorph.checksum import (
    EMPTY_AGGREGATE,
    combine,
    differing_fields,
    display_id,
    document_hash,
    id_key,
)
from polymorph.extractor import ExtractError, extract_batches
from polymorph.manifest import Manifest
from polymorph.mongo_loader import LoadError
from polymorph.pipeline import (
    CollectionPlan,
    make_counters,
    open_pipeline,
    prefetch_children,
    process_document,
)

DEFAULT_SAMPLE_LIMIT = 20
TARGET_CHUNK = 1000  # document ids per $in query
EXTRAS_CHUNK = 2000  # target ids checked at a time
SQLITE_CHUNK = 500  # keys per SELECT ... IN (...)


# --- results ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Difference:
    kind: str  # missing | mismatch | extra
    id: str  # readable document id
    fields: tuple[str, ...] = ()  # names of the differing fields (mismatch only), never values


@dataclass(frozen=True)
class EmbedAudit:
    """Reconciliation of one embedded table: rows in the table versus rows in documents."""

    label: str
    table: str
    depth: int
    table_rows: int
    consumed: int
    filtered: int
    rejected: int
    null_fk: int
    dangling: int
    unreachable: int

    @property
    def via_unreachable_parent(self) -> int:
        return max(0, self.unreachable - self.null_fk - self.dangling)


@dataclass(frozen=True)
class CollectionAudit:
    name: str
    root_table: str
    root_rows: int  # rows in the root table
    root_read: int  # root rows processed
    filtered: int
    rejected: int
    expected: int  # documents the pipeline produces
    matching: int
    missing: int
    mismatched: int
    extra: int
    target_documents: int
    source_checksum: str
    target_checksum: str
    embeds: tuple[EmbedAudit, ...]
    differences: tuple[Difference, ...]
    reject_samples: tuple[str, ...]
    seconds: float

    @property
    def passed(self) -> bool:
        return self.missing == 0 and self.mismatched == 0 and self.extra == 0

    @property
    def unreachable_rows(self) -> int:
        return sum(embed.unreachable for embed in self.embeds)


@dataclass(frozen=True)
class AuditReport:
    pipeline: str
    source_engine: str
    target_database: str
    collections: tuple[CollectionAudit, ...]
    notes: tuple[str, ...]
    seconds: float

    @property
    def passed(self) -> bool:
        return all(collection.passed for collection in self.collections)

    def total(self, name: str) -> int:
        return sum(getattr(collection, name) for collection in self.collections)

    @property
    def unreachable_rows(self) -> int:
        return sum(collection.unreachable_rows for collection in self.collections)

    def is_clean(self, strict: bool = False) -> bool:
        """True when every document is right (and, with `strict`, no source row was left out)."""
        return self.passed and not (strict and self.unreachable_rows > 0)


# --- reading the databases ------------------------------------------------------------------------


def _read_error(exc: DBAPIError) -> ExtractError:
    lines = str(exc.orig or exc).strip().splitlines()
    return ExtractError(f"Could not read the database: {lines[0] if lines else 'unknown error'}")


def _scalar(source, statement) -> int:
    try:
        with source.connect() as conn:
            return int(conn.execute(statement).scalar_one())
    except DBAPIError as exc:
        raise _read_error(exc) from exc


def _find_documents(collection, ids: Sequence[Any]) -> dict[str, dict[str, Any]]:
    """Fetch documents by `_id`, in chunks. Returns {id key: document}."""
    found: dict[str, dict[str, Any]] = {}
    try:
        for start in range(0, len(ids), TARGET_CHUNK):
            chunk = list(ids[start : start + TARGET_CHUNK])
            for document in collection.find({"_id": {"$in": chunk}}):
                found[id_key(document["_id"])] = document
    except PyMongoError as exc:
        raise LoadError(
            f"Could not read the target collection '{collection.name}': {exc.__class__.__name__}"
        ) from exc
    return found


def _count_documents(collection) -> int:
    try:
        return collection.count_documents({})
    except PyMongoError as exc:
        raise LoadError(
            f"Could not read the target collection '{collection.name}': {exc.__class__.__name__}"
        ) from exc


# --- reconciling source rows with documents ---------------------------------------------------------


def embed_audits(source, plan: CollectionPlan, counters: dict[str, Any]) -> tuple[EmbedAudit, ...]:
    """For every embedded table: rows in the table versus rows that ended up in documents."""
    audits = []
    for node in plan.embed_nodes():
        child = node.sa_table
        counter = counters[node.label]

        table_rows = _scalar(source, select(func.count()).select_from(child))

        null_condition = or_(*[child.c[name].is_(None) for name in node.child_columns])
        null_fk = _scalar(source, select(func.count()).select_from(child).where(null_condition))

        parent = node.parent_table.alias("parent_row")  # an alias, so self-references work
        match = and_(
            *[parent.c[p] == child.c[c] for c, p in zip(node.child_columns, node.parent_columns)]
        )
        has_parent = select(literal(1)).select_from(parent).where(match).exists()
        not_null = and_(*[child.c[name].is_not(None) for name in node.child_columns])
        dangling = _scalar(
            source, select(func.count()).select_from(child).where(not_null, ~has_parent)
        )

        audits.append(
            EmbedAudit(
                label=node.label,
                table=node.table.name,
                depth=node.depth,
                table_rows=table_rows,
                consumed=counter.read,
                filtered=counter.filtered,
                rejected=counter.rejected,
                null_fk=null_fk,
                dangling=dangling,
                unreachable=max(0, table_rows - counter.read),
            )
        )
    return tuple(audits)


# --- extras ---------------------------------------------------------------------------------------------


def _unexpected(conn: sqlite3.Connection, ids: Sequence[Any]) -> list[str]:
    """Readable ids, from `ids`, that are not in the expected set."""
    keys = {id_key(value): value for value in ids}
    present: set[str] = set()
    items = list(keys)
    for start in range(0, len(items), SQLITE_CHUNK):
        chunk = items[start : start + SQLITE_CHUNK]
        marks = ",".join("?" * len(chunk))
        present.update(
            row[0] for row in conn.execute(f"SELECT k FROM expected WHERE k IN ({marks})", chunk)
        )
    return [display_id(keys[key]) for key in items if key not in present]


def find_extra_ids(
    source, collection, plan: CollectionPlan, batch_size: int, limit: int
) -> list[str]:
    """List up to `limit` documents of the target that the pipeline does not produce.

    A second pass over the source collects the expected ids in a temporary SQLite
    file (bounded memory, any key type); the target ids are then checked against it.
    """
    if limit < 1:
        return []

    extras: list[str] = []
    with tempfile.TemporaryDirectory(prefix="polymorph-verify-") as folder:
        conn = sqlite3.connect(Path(folder) / "expected.sqlite")
        try:
            conn.execute("CREATE TABLE expected (k TEXT PRIMARY KEY) WITHOUT ROWID")
            counters = make_counters(plan)
            for batch in extract_batches(source, plan.root.name, batch_size=batch_size):
                groups: dict[str, Any] = {}
                prefetch_children(source, plan.embeds, batch.rows, groups)
                keys = []
                for row in batch.rows:
                    outcome = process_document(plan, row, groups, counters)
                    if outcome.document is not None:
                        keys.append((id_key(outcome.document["_id"]),))
                conn.executemany("INSERT OR IGNORE INTO expected VALUES (?)", keys)
            conn.commit()

            try:
                pending: list[Any] = []
                cursor = collection.find({}, {"_id": 1}).sort("_id", 1).batch_size(EXTRAS_CHUNK)
                for document in cursor:
                    pending.append(document["_id"])
                    if len(pending) >= EXTRAS_CHUNK:
                        extras.extend(_unexpected(conn, pending))
                        pending = []
                        if len(extras) >= limit:
                            break
                if pending and len(extras) < limit:
                    extras.extend(_unexpected(conn, pending))
            except PyMongoError as exc:
                raise LoadError(
                    f"Could not read the target collection '{collection.name}': "
                    f"{exc.__class__.__name__}"
                ) from exc
        finally:
            conn.close()  # Windows cannot delete a file that is still open
    return extras[:limit]


# --- auditing a collection ----------------------------------------------------------------------------


def audit_collection(
    source,
    collection,
    plan: CollectionPlan,
    batch_size: int,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
) -> CollectionAudit:
    started = time.perf_counter()
    counters = make_counters(plan)

    root_read = filtered = rejected = 0
    expected = matching = missing = mismatched = 0
    source_sum = target_sum = EMPTY_AGGREGATE
    differences: list[Difference] = []
    listed = {"missing": 0, "mismatch": 0}
    reject_samples: list[str] = []

    for batch in extract_batches(source, plan.root.name, batch_size=batch_size):
        groups: dict[str, Any] = {}
        prefetch_children(source, plan.embeds, batch.rows, groups)

        wanted: list[tuple[str, dict[str, Any], str]] = []  # id key, document, digest
        for row in batch.rows:
            root_read += 1
            outcome = process_document(plan, row, groups, counters)
            if outcome.rejection is not None:
                rejected += 1
                if len(reject_samples) < sample_limit:
                    reject_samples.append(outcome.rejection)
            elif outcome.document is None:
                filtered += 1
            else:
                document = outcome.document
                wanted.append((id_key(document["_id"]), document, document_hash(document)))

        found = _find_documents(collection, [document["_id"] for _, document, _ in wanted])
        for key, document, digest in wanted:
            expected += 1
            source_sum = combine(source_sum, digest)
            actual = found.get(key)
            if actual is None:
                missing += 1
                if listed["missing"] < sample_limit:
                    differences.append(Difference("missing", display_id(document["_id"])))
                    listed["missing"] += 1
                continue

            actual_digest = document_hash(actual)
            target_sum = combine(target_sum, actual_digest)
            if actual_digest == digest:
                matching += 1
            else:
                mismatched += 1
                if listed["mismatch"] < sample_limit:
                    fields = tuple(differing_fields(document, actual))
                    differences.append(Difference("mismatch", display_id(document["_id"]), fields))
                    listed["mismatch"] += 1

    target_documents = _count_documents(collection)
    extra = max(0, target_documents - (matching + mismatched))
    if extra:
        for extra_id in find_extra_ids(source, collection, plan, batch_size, min(sample_limit, extra)):
            differences.append(Difference("extra", extra_id))

    return CollectionAudit(
        name=plan.name,
        root_table=plan.root.name,
        root_rows=_scalar(source, select(func.count()).select_from(table(plan.root.name))),
        root_read=root_read,
        filtered=filtered,
        rejected=rejected,
        expected=expected,
        matching=matching,
        missing=missing,
        mismatched=mismatched,
        extra=extra,
        target_documents=target_documents,
        source_checksum=source_sum,
        target_checksum=target_sum,
        embeds=embed_audits(source, plan, counters),
        differences=tuple(differences),
        reject_samples=tuple(reject_samples),
        seconds=time.perf_counter() - started,
    )


def audit_pipeline(
    manifest: Manifest,
    batch_size: int | None = None,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
    on_collection: Callable[[CollectionAudit], None] | None = None,
) -> AuditReport:
    """Audit every collection of a pipeline. Read-only: nothing is written anywhere."""
    started = time.perf_counter()
    size = batch_size or manifest.settings.batch_size
    with open_pipeline(manifest) as opened:
        audits = []
        for plan in opened.plans:
            audit = audit_collection(
                opened.source, opened.collections[plan.name], plan, size, sample_limit
            )
            audits.append(audit)
            if on_collection is not None:
                on_collection(audit)
        return AuditReport(
            pipeline=manifest.name,
            source_engine=opened.source.dialect.name,
            target_database=opened.database.name,
            collections=tuple(audits),
            notes=tuple(opened.notes),
            seconds=time.perf_counter() - started,
        )


# --- formatting ---------------------------------------------------------------------------------------

AUDIT_HEADER = (
    f"{'COLLECTION':<26}{'EXPECTED':>10}{'MATCHING':>10}{'MISSING':>9}"
    f"{'MISMATCHED':>12}{'EXTRA':>7}  STATUS"
)
PLAN_HEADER = (
    f"{'COLLECTION':<26}{'READ':>9}{'FILTERED':>10}{'REJECTED':>10}"
    f"{'CREATE':>9}{'UPDATE':>9}{'UNCHANGED':>11}"
)


def format_audit_row(audit: CollectionAudit) -> str:
    status = "OK" if audit.passed else "DIFFERENT"
    return (
        f"{audit.name:<26}{audit.expected:>10,}{audit.matching:>10,}{audit.missing:>9,}"
        f"{audit.mismatched:>12,}{audit.extra:>7,}  {status}"
    )


def format_embed_audit(embed: EmbedAudit) -> str:
    name = f"{'  ' * embed.depth}+ {embed.table}"
    text = f"{name:<26}{embed.table_rows:>9,} rows in table, {embed.consumed:,} in documents"
    if embed.unreachable:
        text += f", {embed.unreachable:,} unreachable"
    return text


def format_plan_row(audit: CollectionAudit) -> str:
    return (
        f"{audit.name:<26}{audit.root_read:>9,}{audit.filtered:>10,}{audit.rejected:>10,}"
        f"{audit.missing:>9,}{audit.mismatched:>9,}{audit.matching:>11,}"
    )


def format_plan_embed(embed: EmbedAudit) -> str:
    name = f"{'  ' * embed.depth}+ {embed.table}"
    return f"{name:<26}{embed.consumed:>9,}{embed.filtered:>10,}{embed.rejected:>10,}"