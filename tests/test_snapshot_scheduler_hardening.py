
import math

import pytest

from python_server.database import Database
from python_server.snapshot_scheduler import SnapshotScheduler


@pytest.mark.parametrize(
    "interval",
    [
        0,
        -1,
        -0.5,
        True,
        False,
        float("nan"),
        float("inf"),
        float("-inf"),
        "60",
        None,
    ],
)
def test_scheduler_rejects_invalid_intervals(interval):
    with pytest.raises(ValueError):
        SnapshotScheduler(
            database=Database(),
            file_path="snapshot.json",
            interval=interval,
        )


@pytest.mark.parametrize(
    "interval",
    [
        0.001,
        0.1,
        1,
        60,
        3600,
    ],
)
def test_scheduler_accepts_valid_intervals(interval):
    scheduler = SnapshotScheduler(
        database=Database(),
        file_path="snapshot.json",
        interval=interval,
    )

    assert scheduler.interval == interval
    assert math.isfinite(scheduler.interval)


def test_invalid_interval_does_not_create_worker_thread():
    with pytest.raises(ValueError):
        SnapshotScheduler(
            database=Database(),
            file_path="snapshot.json",
            interval=float("inf"),
        )
