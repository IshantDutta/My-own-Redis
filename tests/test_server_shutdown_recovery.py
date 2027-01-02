
import pytest

from python_server.server import RedisServer


def test_shutdown_can_retry_after_snapshot_failure(
    tmp_path,
    monkeypatch,
):
    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=tmp_path / "snapshot.json",
    )

    server._persistence_loaded = True

    original_save = server.persistence.save
    calls = {"count": 0}

    def fail_once(database, file_path):
        calls["count"] += 1

        if calls["count"] == 1:
            raise OSError("Simulated final snapshot failure")

        return original_save(database, file_path)

    monkeypatch.setattr(
        server.persistence,
        "save",
        fail_once,
    )

    with pytest.raises(OSError, match="Simulated final snapshot failure"):
        server.shutdown()

    assert server._shutdown_complete is False
    assert server.persistence_path.exists() is False

    # A second shutdown attempt should retry the final snapshot.
    server.shutdown()

    assert calls["count"] == 2
    assert server._shutdown_complete is True
    assert server.persistence_path.exists() is True
    assert server.checkpoint_path.exists() is True


def test_failed_shutdown_does_not_write_checkpoint(
    tmp_path,
    monkeypatch,
):
    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=tmp_path / "snapshot.json",
    )

    server._persistence_loaded = True

    def fail_save(database, file_path):
        raise OSError("Snapshot write failed")

    monkeypatch.setattr(
        server.persistence,
        "save",
        fail_save,
    )

    checkpoint_calls = []

    original_checkpoint_save = server.checkpoint_manager.save

    def track_checkpoint_save(snapshot_file, sequence):
        checkpoint_calls.append((snapshot_file, sequence))
        return original_checkpoint_save(snapshot_file, sequence)

    monkeypatch.setattr(
        server.checkpoint_manager,
        "save",
        track_checkpoint_save,
    )

    with pytest.raises(OSError, match="Snapshot write failed"):
        server.shutdown()

    assert checkpoint_calls == []
    assert server._shutdown_complete is False
