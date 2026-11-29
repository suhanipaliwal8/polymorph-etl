import pytest

from polymorph.demo.concurrency_benchmark import run

pytestmark = pytest.mark.integration


def test_every_worker_count_reads_the_same_rows(mongo_target):
    # mongo_target only makes the test skip (or fail in CI) when MongoDB is not running.
    results = run(customers=60, latency_ms=2, batch_size=10, worker_counts=[1, 3])

    assert [item.workers for item in results] == [1, 3]
    assert len({item.rows_read for item in results}) == 1
    assert all(item.seconds > 0 for item in results)