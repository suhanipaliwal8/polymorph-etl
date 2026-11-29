"""Measure how the number of workers changes throughput.

A MongoDB on the same machine answers in well under a millisecond, which hides
what concurrency is for. Each write is therefore slowed down by --latency-ms,
like a database on the other side of a network.

Usage:
    python -m polymorph.demo.concurrency_benchmark
    python -m polymorph.demo.concurrency_benchmark --latency-ms 30 --customers 3000
    python -m polymorph.demo.concurrency_benchmark --latency-ms 0
"""

from __future__ import annotations

import argparse
import contextlib
import io
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from pymongo import MongoClient

import polymorph.pipeline as pipeline
from polymorph.demo.seed import seed
from polymorph.manifest import Manifest

DEFAULT_MONGO = "mongodb://localhost:27018"

FOLDED = {
    "customers": {
        "from": "customers",
        "embed": [
            {"table": "customer_profiles", "as": "profile", "relation": "one"},
            {
                "table": "orders",
                "as": "orders",
                "relation": "many",
                "embed": [{"table": "order_items", "as": "items", "relation": "many"}],
            },
        ],
    }
}


@dataclass(frozen=True)
class BenchmarkResult:
    workers: int
    seconds: float
    rows_read: int


def run(
    customers: int,
    latency_ms: float,
    batch_size: int,
    worker_counts: list[int],
    mongo_base: str = DEFAULT_MONGO,
) -> list[BenchmarkResult]:
    real_write = pipeline.write_documents

    def slow_write(collection, documents):
        time.sleep(latency_ms / 1000)  # pretend the database is far away
        return real_write(collection, documents)

    results: list[BenchmarkResult] = []
    client = MongoClient(mongo_base, serverSelectionTimeoutMS=3000)
    try:
        with tempfile.TemporaryDirectory() as folder:
            source_url = f"sqlite:///{(Path(folder) / 'bench.db').as_posix()}"
            with contextlib.redirect_stdout(io.StringIO()):  # hide the seed's row counts
                seed(source_url, customers)

            pipeline.write_documents = slow_write
            try:
                for workers in worker_counts:
                    database = f"polymorph_bench_{uuid.uuid4().hex[:8]}"
                    manifest = Manifest.model_validate(
                        {
                            "version": 1,
                            "name": "bench",
                            "mode": "sql-to-nosql",
                            "source": {"url": source_url},
                            "target": {"url": f"{mongo_base.rstrip('/')}/{database}"},
                            "settings": {"batch_size": batch_size, "workers": workers},
                            "collections": FOLDED,
                        }
                    )
                    try:
                        started = time.perf_counter()
                        summary = pipeline.run_pipeline(manifest)
                        elapsed = time.perf_counter() - started
                    finally:
                        client.drop_database(database)
                    results.append(BenchmarkResult(workers, elapsed, summary.rows_read))
            finally:
                pipeline.write_documents = real_write
    finally:
        client.close()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Workers versus throughput.")
    parser.add_argument("--customers", type=int, default=2000)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--latency-ms", type=float, default=30.0)
    parser.add_argument("--mongo-url", default=DEFAULT_MONGO)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    args = parser.parse_args()

    print(
        f"Folding {args.customers:,} customers with their orders and items; "
        f"batch size {args.batch_size}, simulated write latency {args.latency_ms:g} ms"
    )
    results = run(
        args.customers, args.latency_ms, args.batch_size, args.workers, args.mongo_url
    )

    base = results[0].seconds
    print(f"{'workers':>8}{'seconds':>10}{'source rows/s':>15}{'speedup':>9}")
    for item in results:
        print(
            f"{item.workers:>8}{item.seconds:>10.2f}"
            f"{item.rows_read / item.seconds:>15,.0f}{base / item.seconds:>8.1f}x"
        )


if __name__ == "__main__":
    main()