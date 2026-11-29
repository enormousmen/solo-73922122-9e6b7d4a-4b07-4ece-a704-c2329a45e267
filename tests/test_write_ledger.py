"""Write ledger: per-commit WAL frame counts across writes and checkpoints."""

from __future__ import annotations

import threading

from app import db as db_module
from app.walstats import read_wal_snapshot


def _add(client, waybill="YD20261129007", scanned_at="2026-11-29 18:00:00"):
    response = client.post(
        "/api/scans",
        json={
            "waybill_no": waybill,
            "scan_type": "揽收",
            "location": "测试网点",
            "scanned_at": scanned_at,
            "note": "写入台账测试",
        },
    )
    assert response.status_code == 201, response.get_json()
    return response.get_json()


def _correct(client, scan_id, **fields):
    response = client.post(f"/api/scans/{scan_id}", json=fields)
    assert response.status_code == 200, response.get_json()
    return response.get_json()


def _writes(client):
    return client.get("/api/state").get_json()["writes"]


def test_dashboard_shows_write_ledger_and_restart_button(client):
    body = client.get("/").get_data(as_text=True)
    assert "本次运行写入记录" in body
    assert "最近 20 笔" in body
    assert "RESTART 检查点" in body
    assert "未测得" in body


def test_each_commit_records_frames_for_that_commit(client, app):
    store = app.extensions["waybill_store"]
    wal = db_module.wal_path(store.db_path)

    first = _add(client)
    assert first["write"]["measured"] is True
    assert first["write"]["frames"] > 0
    assert first["write"]["scan_id"] == first["scan"]["id"]
    assert first["write"]["revision"] == 1
    assert first["write"]["action"] == "insert"

    # Two commits in the same WAL generation: their frames add up to the
    # generation's commit frame.
    second = _add(client, waybill="YD20261129008", scanned_at="2026-11-29 18:01:00")
    snapshot = read_wal_snapshot(wal)
    assert snapshot is not None
    assert first["write"]["wal_generation"] == second["write"]["wal_generation"]
    assert first["write"]["frames"] + second["write"]["frames"] == snapshot.commit_frame

    corrected = _correct(client, first["scan"]["id"], location="更正后的地点")
    assert corrected["changed"] is True
    assert corrected["write"]["action"] == "update"
    assert corrected["write"]["revision"] == 2
    assert corrected["write"]["frames"] > 0
    snapshot = read_wal_snapshot(wal)
    assert (
        first["write"]["frames"]
        + second["write"]["frames"]
        + corrected["write"]["frames"]
        == snapshot.commit_frame
    )


def test_ledger_is_newest_first_and_limited_to_20(client):
    for i in range(25):
        _add(client, waybill=f"YD20261129{i:03d}", scanned_at=f"2026-11-29 18:{i:02d}:00")
    writes = _writes(client)
    assert len(writes) == 20
    sequences = [entry["seq"] for entry in writes]
    assert sequences == sorted(sequences, reverse=True)
    assert sequences[0] == 25
    assert sequences[-1] == 6


def test_failed_and_unchanged_requests_are_not_listed(client):
    added = _add(client)
    before = _writes(client)
    assert len(before) == 1

    failed = client.post(
        "/api/scans",
        json={
            "waybill_no": "bad waybill!",
            "scan_type": "揽收",
            "location": "网点",
            "scanned_at": "2026-11-29 18:00:00",
        },
    )
    assert failed.status_code == 400

    missing = client.post("/api/scans/999999", json={"location": "不存在"})
    assert missing.status_code == 404

    unchanged = _correct(client, added["scan"]["id"], location=added["scan"]["location"])
    assert unchanged["changed"] is False
    assert unchanged["write"] is None

    assert len(_writes(client)) == len(before)


def test_truncate_checkpoint_keeps_old_entries_readable(client):
    first = _add(client)
    checkpoint = client.post("/api/checkpoint").get_json()["checkpoint"]
    assert checkpoint["busy"] == 0
    assert checkpoint["after_bytes"] == 0

    writes = _writes(client)
    assert [entry["seq"] for entry in writes] == [first["write"]["seq"]]
    assert writes[0]["frames"] == first["write"]["frames"]

    after = _add(client, waybill="YD20261129008", scanned_at="2026-11-29 18:01:00")
    assert after["write"]["measured"] is True
    assert after["write"]["frames"] == first["write"]["frames"]
    assert len(_writes(client)) == 2


def test_restart_reuses_same_size_file_but_counts_this_commit(client, app):
    store = app.extensions["waybill_store"]
    wal = db_module.wal_path(store.db_path)
    first = _add(client)

    before_restart = read_wal_snapshot(wal)
    assert before_restart is not None and before_restart.size > 0

    restart = client.post("/api/checkpoint", json={"mode": "RESTART"}).get_json()[
        "checkpoint"
    ]
    assert restart["mode"] == "RESTART"
    assert restart["busy"] == 0
    assert restart["after_bytes"] == restart["before_bytes"] == before_restart.size

    # Same file size, new generation: the next commit is counted from frame 1.
    second = _add(client, waybill="YD20261129008", scanned_at="2026-11-29 18:01:00")
    assert second["write"]["measured"] is True
    assert second["write"]["frames"] == first["write"]["frames"]
    assert second["write"]["wal_generation"] != first["write"]["wal_generation"]
    assert second["write"]["wal_after_size"] == second["write"]["wal_before_size"]

    snapshot = read_wal_snapshot(wal)
    assert snapshot is not None
    assert snapshot.salt_text == second["write"]["wal_generation"]
    assert second["write"]["frames"] == snapshot.commit_frame

    # The pre-checkpoint reading is still listed unchanged.
    writes = _writes(client)
    assert [entry["seq"] for entry in writes] == [
        second["write"]["seq"],
        first["write"]["seq"],
    ]
    assert writes[1]["frames"] == first["write"]["frames"]


def test_measurement_never_runs_a_checkpoint(client, app, monkeypatch):
    store = app.extensions["waybill_store"]
    calls = []
    real = store.try_checkpoint

    def spy(trigger, mode="TRUNCATE"):
        calls.append((trigger, mode))
        return real(trigger, mode)

    monkeypatch.setattr(store, "try_checkpoint", spy)
    added = _add(client)
    _correct(client, added["scan"]["id"], note="只测量，不检查点")
    assert calls == []
    assert added["write"]["measured"] is True


def test_unmeasurable_commit_is_marked_but_still_effective(client, app, monkeypatch):
    store = app.extensions["waybill_store"]
    monkeypatch.setattr(store, "_wal_snapshot", lambda: None)

    added = _add(client)
    assert added["write"]["measured"] is False
    assert added["write"]["frames"] is None
    assert added["write"]["reason"]

    # The scan is committed and visible despite the failed measurement.
    assert client.get("/api/state").get_json()["scan_count"] >= 24
    corrected = _correct(client, added["scan"]["id"], location="仍然可以更正")
    assert corrected["changed"] is True
    assert corrected["write"]["measured"] is False

    writes = _writes(client)
    assert all(entry["measured"] is False for entry in writes)
    assert {entry["scan_id"] for entry in writes} == {added["scan"]["id"]}

    body = client.get("/").get_data(as_text=True)
    assert "未测得" in body


def test_checkpoint_mode_validation(client):
    bad = client.post("/api/checkpoint", json={"mode": "PASSIVE"})
    assert bad.status_code == 400
    assert bad.get_json()["ok"] is False


def test_interleaved_writes_and_checkpoints_keep_per_commit_counts(app):
    """Concurrent writers plus RESTART/TRUNCATE checkpoints stay attributable.

    The store serialises every write and checkpoint through ``_write_lock``, so
    each ledger entry's frame count must still belong to its own commit.  After
    the writers stop, the frames per generation must add up exactly to the
    generation's last commit frame in the WAL.
    """

    store = app.extensions["waybill_store"]
    wal = db_module.wal_path(store.db_path)
    stop = threading.Event()
    errors: list[BaseException] = []
    writes_seen: list[dict] = []
    lock = threading.Lock()

    def writer(worker: int) -> None:
        try:
            for i in range(8):
                row, entry = store.add_scan(
                    waybill_no=f"YD2026119{worker:02d}{i:03d}",
                    scan_type="揽收",
                    location=f"并发网点 {worker}",
                    scanned_at=f"2026-11-29 20:{worker:02d}:{i:02d}",
                    note="并发写入",
                )
                with lock:
                    writes_seen.append(entry)
                if i % 3 == 0:
                    _, changed, update_entry = store.correct_scan(
                        row["id"], {"note": f"并发更正 {worker}-{i}"}
                    )
                    assert changed is True
                    with lock:
                        writes_seen.append(update_entry)
        except BaseException as exc:  # noqa: BLE001 - surfaced by the assertion below
            errors.append(exc)

    def checkpointer() -> None:
        try:
            modes = ("RESTART", "RESTART", "TRUNCATE")
            index = 0
            while not stop.is_set():
                store.try_checkpoint("test-interleave", modes[index % len(modes)])
                index += 1
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    checkpoint_threads = [threading.Thread(target=checkpointer) for _ in range(2)]
    writer_threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
    for thread in checkpoint_threads:
        thread.start()
    for thread in writer_threads:
        thread.start()
    for thread in writer_threads:
        thread.join()
    stop.set()
    for thread in checkpoint_threads:
        thread.join()
    assert not errors, errors

    # Every successful commit is in the ledger, once, with a plausible count.
    assert len(store.effective_writes(db_module.MAX_WRITE_LEDGER)) == len(writes_seen)
    assert all(entry["measured"] is True for entry in writes_seen)
    assert all(entry["frames"] >= 1 for entry in writes_seen)

    # Do one final write with no checkpoints running, then prove the entries of
    # the current WAL generation add up to its last commit frame.
    _, last = store.add_scan(
        waybill_no="YD20261199999",
        scan_type="签收",
        location="最终核对点",
        scanned_at="2026-11-29 23:59:00",
        note="最终写入",
    )
    snapshot = read_wal_snapshot(wal)
    assert snapshot is not None and snapshot.commit_frame > 0
    assert last["wal_generation"] == snapshot.salt_text
    same_generation = [
        entry
        for entry in store.effective_writes(db_module.MAX_WRITE_LEDGER)
        if entry["wal_generation"] == snapshot.salt_text
    ]
    assert len(same_generation) >= 1
    assert sum(entry["frames"] for entry in same_generation) == snapshot.commit_frame
