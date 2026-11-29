"""Unit-level checks of the WAL frame parser and its checkpoint semantics."""

from __future__ import annotations

import os
import sqlite3

from app.walstats import frames_between, read_wal_snapshot


def _connect(path):
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA wal_autocheckpoint = 0")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def _insert(conn, count=1, size=40):
    conn.execute("BEGIN IMMEDIATE")
    for _ in range(count):
        conn.execute("INSERT INTO t (value) VALUES (?)", ("x" * size,))
    conn.execute("COMMIT")


def test_missing_wal_is_an_empty_snapshot(tmp_path):
    snapshot = read_wal_snapshot(tmp_path / "nope.db-wal")
    assert snapshot is not None
    assert snapshot.size == 0
    assert snapshot.frames == 0
    assert snapshot.commit_frame == 0
    assert frames_between(None, snapshot) is None


def test_frames_are_counted_per_commit_and_survive_restart(tmp_path):
    db_path = str(tmp_path / "probe.db")
    conn = _connect(db_path)
    try:
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        wal = db_path + "-wal"

        empty = read_wal_snapshot(wal)
        assert empty is not None and empty.size == 0

        # First commit after TRUNCATE starts frame 1.
        _insert(conn)
        first = read_wal_snapshot(wal)
        assert first is not None and first.commit_frame > 0
        assert frames_between(empty, first) == first.commit_frame

        # A transaction spilling multiple pages costs more frames than one
        # page-sized insert.
        before = read_wal_snapshot(wal)
        _insert(conn, count=3, size=6000)
        after = read_wal_snapshot(wal)
        many = frames_between(before, after)
        assert many is not None and many > first.commit_frame
        assert after.commit_frame == before.commit_frame + many

        # Rollback writes nothing and is not a commit.
        before = read_wal_snapshot(wal)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO t (value) VALUES ('rolled back')")
        conn.execute("ROLLBACK")
        assert read_wal_snapshot(wal) == before

        # RESTART keeps the file size but reuses it from frame 1 with a new salt.
        size = os.stat(wal).st_size
        conn.execute("PRAGMA wal_checkpoint(RESTART)")
        restarted = read_wal_snapshot(wal)
        assert restarted is not None
        assert restarted.size == size
        _insert(conn)
        after = read_wal_snapshot(wal)
        assert after.commit_frame > 0
        assert after.salt != before.salt
        # Same size as before, but the commit is counted from frame 1, not as
        # "the whole file is new".
        assert frames_between(restarted, after) == after.commit_frame
        assert after.size == size
    finally:
        conn.close()


def test_frames_between_rejects_unmeasurable_transitions():
    class Snap:
        def __init__(self, salt, commit):
            self.salt = salt
            self.commit_frame = commit

    assert frames_between(None, Snap((1, 2), 4)) is None
    assert frames_between(Snap((1, 2), 4), None) is None
    assert frames_between(Snap((1, 2), 4), Snap((1, 2), 0)) is None
    # Same generation but frames moved backwards: unmeasured, not negative.
    assert frames_between(Snap((1, 2), 4), Snap((1, 2), 3)) is None
    # New generation: count from frame 1.
    assert frames_between(Snap((1, 2), 9), Snap((3, 4), 5)) == 5
