"""Revision tests: replacing a mistyped shard without disturbing merges.

Covers the contract:

* a revised shard's new text is used by subsequent merges and by any later
  recompute during decommission;
* a merge accepted before the revision keeps counting the old generation,
  even if it has not opened that shard yet;
* only the revised shard is recomputed;
* the superseded word-count file no longer occupies the executor tmpfs once
  the revision response returns;
* a revision that races a handoff (or vice versa) loses with 409;
* a failed write or manifest registration leaves old text, old counts and
  old ownership in place.
"""
from __future__ import annotations

import json
import os
import threading
from collections import Counter

import pytest

from tests.conftest import MergeThread, set_delays


def _submit(client, job, executor, text, shard_id):
    r = client.post(
        "/jobs/shards",
        json={"job_id": job, "executor_id": executor, "text": text,
              "shard_id": shard_id},
    )
    assert r.status_code == 201, r.text
    return r.json()


def _revise(client, job, shard_id, text):
    return client.post(
        f"/jobs/{job}/shards/{shard_id}/revise", json={"text": text}
    )


def _files_under(root):
    out = []
    for base, _, files in os.walk(root):
        out.extend(os.path.join(base, name) for name in files)
    return out


def _tmpfs_bytes(env, executor):
    return sum(
        os.path.getsize(p)
        for p in _files_under(env["dirs"][executor])
        if p.endswith(".wc.json")
    )


def test_revision_replaces_text_and_only_recomputes_that_shard(env):
    client = env["client"]
    first = _submit(client, "job", "exec-a", "old words old", 0)
    _submit(client, "job", "exec-a", "untouched shard", 1)
    other_before = client.get("/executors").json()
    untouched_before = next(
        s for e in other_before for s in e["shards"] if s["shard_id"] == 1
    )

    r = _revise(client, "job", 0, "new text text text")
    assert r.status_code == 200, r.text
    info = r.json()
    assert info["generation"] == 1
    assert info["executor_id"] == "exec-a"
    assert info["original_path"] == first["original_path"]
    with open(info["original_path"]) as fh:
        assert fh.read() == "new text text text"
    with open(info["path"]) as fh:
        assert json.load(fh) == {"new": 1, "text": 3}

    merged = client.get("/jobs/job/word-count").json()
    assert Counter(merged["word_counts"]) == Counter(
        {"new": 1, "text": 3, "untouched": 1, "shard": 1}
    )
    assert merged["shards_merged"] == 2

    # The untouched shard's file and location were not touched at all.
    status = client.get("/executors").json()
    untouched_after = next(
        s for e in status for s in e["shards"] if s["shard_id"] == 1
    )
    assert untouched_after == untouched_before


def test_old_tmpfs_file_is_released_before_response(env):
    client = env["client"]
    info = _submit(client, "job", "exec-a", "alpha beta alpha", 0)

    r = _revise(client, "job", 0, "gamma")
    assert r.status_code == 200
    new_path = r.json()["path"]
    assert new_path != info["path"]
    # The path the manifest used to point at no longer exists on tmpfs.
    assert not os.path.exists(info["path"])
    # Only the new generation occupies the executor directory: the old
    # word-count file's tmpfs bytes are released before the response.
    live = [p for p in _files_under(env["dirs"]["exec-a"]) if p.endswith(".wc.json")]
    assert live == [new_path]
    # With no merge in flight the superseded file needs no parking at all.
    retired = _files_under(os.path.join(env["base"], "state", "retired"))
    assert retired == []
    # Nothing was ever parked inside an executor tree.
    for path in retired:
        assert not path.startswith(env["dirs"]["exec-a"])
        assert not path.startswith(env["dirs"]["exec-b"])


def test_superseded_file_is_parked_for_inflight_merge_then_gc(env):
    """An accepted merge keeps the old generation readable in the retired area."""
    client = env["client"]
    info = _submit(client, "job", "exec-a", "alpha alpha", 0)
    old_size = info["size_bytes"]
    set_delays(env, merge_delay=0.25)

    merge = MergeThread(client, "job")
    merge.start()
    threading.Event().wait(0.1)  # merge snapshotted and is inside its delay

    r = _revise(client, "job", 0, "omega omega omega")
    assert r.status_code == 200
    retired = _files_under(os.path.join(env["base"], "state", "retired"))
    assert len(retired) == 1 and os.path.getsize(retired[0]) == old_size
    assert not retired[0].startswith(env["dirs"]["exec-a"])
    assert not retired[0].startswith(env["dirs"]["exec-b"])

    merge.join(timeout=30)
    assert Counter(merge.response.json()["word_counts"]) == Counter({"alpha": 2})
    # Once the last pinning merge finished, the parked generation is gone.
    assert _files_under(os.path.join(env["base"], "state", "retired")) == []


def test_merge_accepted_before_revision_counts_old_version_once(env):
    """A merge that snapshotted the old generation still counts it once."""
    client = env["client"]
    _submit(client, "job", "exec-a", "alpha alpha", 0)
    _submit(client, "job", "exec-a", "beta", 1)
    set_delays(env, merge_delay=0.2)

    merge = MergeThread(client, "job")
    merge.start()
    # Long enough for the merge to snapshot and block inside shard 0's read
    # delay, so the revision lands before that shard's file is opened.
    threading.Event().wait(0.1)

    r = _revise(client, "job", 0, "omega omega omega")
    assert r.status_code == 200, r.text
    merge.join(timeout=30)

    assert merge.exc is None
    body = merge.response.json()
    assert body["shards_merged"] == 2
    assert Counter(body["word_counts"]) == Counter({"alpha": 2, "beta": 1})
    assert {d["generation"] for d in body["shard_detail"] if d["shard_id"] == 0} == {0}

    # A merge started after the revision only sees the new version.
    after = client.get("/jobs/job/word-count").json()
    assert Counter(after["word_counts"]) == Counter({"omega": 3, "beta": 1})


def test_two_merges_one_before_one_after_revision(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "one one", 0)
    set_delays(env, merge_delay=0.25)

    before = MergeThread(client, "job")
    before.start()
    threading.Event().wait(0.1)  # snapshot taken inside the read delay

    assert _revise(client, "job", 0, "two").status_code == 200
    after = MergeThread(client, "job")
    after.start()

    before.join(timeout=30)
    after.join(timeout=30)
    assert Counter(before.response.json()["word_counts"]) == Counter({"one": 2})
    assert Counter(after.response.json()["word_counts"]) == Counter({"two": 1})


def test_recompute_during_later_decommission_uses_revised_text(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "stale stale stale", 0)
    _submit(client, "job", "exec-a", "tiny", 1)
    _submit(client, "job", "exec-a", "mid mid", 2)
    assert _revise(client, "job", 0, "fresh").status_code == 200

    # The revised shard is the largest word-count file, so handoff recomputes
    # it; that recompute must read the new original text.
    statuses = client.get("/executors").json()
    a = next(e for e in statuses if e["executor_id"] == "exec-a")
    assert max(a["shards"], key=lambda s: s["size_bytes"])["shard_id"] == 0
    dec = client.post(
        "/executors/decommission",
        json={"executor_id": "exec-a", "copy_byte_budget": 10**9},
    ).json()
    assert dec["success"] is True
    assert dec["recomputed_shard_id"] == 0
    merged = client.get("/jobs/job/word-count").json()
    assert Counter(merged["word_counts"]) == Counter({"fresh": 1, "tiny": 1, "mid": 2})


def test_revision_during_handoff_is_rejected_with_409(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "alpha", 0)
    _submit(client, "job", "exec-a", "beta", 1)
    set_delays(env, handoff_delay=0.3)

    result = {}

    def do_decommission():
        result["dec"] = client.post(
            "/executors/decommission",
            json={"executor_id": "exec-a", "copy_byte_budget": 10**9},
        )

    t = threading.Thread(target=do_decommission)
    t.start()
    # Let the handoff enter DECOMMISSIONING and start staging.
    threading.Event().wait(0.15)
    r = _revise(client, "job", 0, "changed")
    t.join(timeout=30)

    assert r.status_code == 409
    assert result["dec"].json()["success"] is True
    # The handoff moved the old version; the revision never landed.
    merged = client.get("/jobs/job/word-count").json()
    assert Counter(merged["word_counts"]) == Counter({"alpha": 1, "beta": 1})
    assert all(d["generation"] == 0 for d in merged["shard_detail"])


def test_handoff_during_revision_is_rejected_with_409(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "alpha " * 5, 0)
    _submit(client, "job", "exec-a", "beta", 1)

    store = env["store"]
    import app.store as store_mod

    original_copy = store_mod._atomic_write_json
    entered = threading.Event()
    release = threading.Event()

    def slow_write(path, payload):
        if path.endswith("gen-1.wc.json"):
            entered.set()
            release.wait(timeout=10)
        return original_copy(path, payload)

    store_mod._atomic_write_json = slow_write
    try:
        revision_result = {}

        def do_revision():
            revision_result["r"] = _revise(client, "job", 0, "omega")

        t = threading.Thread(target=do_revision)
        t.start()
        assert entered.wait(timeout=10), "revision never reached its write phase"
        dec = client.post(
            "/executors/decommission",
            json={"executor_id": "exec-a", "copy_byte_budget": 10**9},
        )
        release.set()
        t.join(timeout=30)
    finally:
        store_mod._atomic_write_json = original_copy

    assert dec.status_code == 409
    assert revision_result["r"].status_code == 200
    # Revision won; the executor is still ACTIVE and the new text is live.
    assert store.manifest.executors["exec-a"].state == "ACTIVE"
    statuses = {e["executor_id"]: e["state"] for e in client.get("/executors").json()}
    assert statuses == {"exec-a": "ACTIVE", "exec-b": "ACTIVE"}
    merged = client.get("/jobs/job/word-count").json()
    assert Counter(merged["word_counts"]) == Counter({"omega": 1, "beta": 1})


def test_revision_unknown_shard_and_job(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "x", 0)
    assert _revise(client, "job", 9, "y").status_code == 404
    assert _revise(client, "nope", 0, "y").status_code == 404


def test_revision_on_non_active_executor_is_conflict(env):
    """Once an executor left ACTIVE its shards are frozen against revision."""
    from app.store import ConflictError, STATE_DECOMMISSIONED, STATE_DECOMMISSIONING

    client = env["client"]
    _submit(client, "job", "exec-a", "x", 0)
    store = env["store"]

    for state in (STATE_DECOMMISSIONING, STATE_DECOMMISSIONED):
        store.manifest.executors["exec-a"].state = state
        with pytest.raises(ConflictError):
            store.revise_shard("job", 0, "y")
        # The failed attempts changed nothing.
        merged = client.get("/jobs/job/word-count").json()
        assert merged["word_counts"] == {"x": 1}
        assert merged["shard_detail"][0]["generation"] == 0

    store.manifest.executors["exec-a"].state = "ACTIVE"
    assert _revise(client, "job", 0, "y").status_code == 200


def test_failed_registration_keeps_old_text_counts_and_owner(env, monkeypatch):
    client = env["client"]
    info = _submit(client, "job", "exec-a", "old old", 0)
    _submit(client, "job", "exec-a", "keep", 1)
    store = env["store"]

    def boom():
        raise OSError("simulated manifest disk failure")

    monkeypatch.setattr(store, "_persist_locked", boom)

    r = _revise(client, "job", 0, "new new new")
    assert r.status_code == 500
    monkeypatch.undo()

    # Old original, old word-count file, old path and old ownership remain.
    with open(info["original_path"]) as fh:
        assert fh.read() == "old old"
    with open(info["path"]) as fh:
        assert json.load(fh) == {"old": 2}
    merged = client.get("/jobs/job/word-count").json()
    assert Counter(merged["word_counts"]) == Counter({"old": 2, "keep": 1})
    assert all(d["generation"] == 0 for d in merged["shard_detail"])
    assert all(d["executor_id"] == "exec-a" for d in merged["shard_detail"])
    # No half-written generation lingers on the tmpfs.
    assert sorted(
        os.path.basename(p)
        for p in _files_under(env["dirs"]["exec-a"])
        if p.endswith(".wc.json")
    ) == ["shard-0.wc.json", "shard-1.wc.json"]


def test_failed_word_count_write_keeps_old_files(env, monkeypatch):
    client = env["client"]
    info = _submit(client, "job", "exec-a", "old", 0)
    import app.store as store_mod

    original_write = store_mod._atomic_write_json

    def flaky(path, payload):
        if "gen-1" in path:
            raise OSError("simulated tmpfs full")
        return original_write(path, payload)

    monkeypatch.setattr(store_mod, "_atomic_write_json", flaky)
    r = _revise(client, "job", 0, "new")
    monkeypatch.setattr(store_mod, "_atomic_write_json", original_write)

    assert r.status_code == 500
    with open(info["original_path"]) as fh:
        assert fh.read() == "old"
    with open(info["path"]) as fh:
        assert json.load(fh) == {"old": 1}
    merged = client.get("/jobs/job/word-count").json()
    assert merged["word_counts"] == {"old": 1}


def test_revision_survives_restart(env):
    client = env["client"]
    _submit(client, "job", "exec-a", "old", 0)
    revised = _revise(client, "job", 0, "new new").json()
    assert revised["generation"] == 1

    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.store import Store

    restarted = Store(env["cfg"])
    with TestClient(create_app(restarted)) as new_client:
        body = new_client.get("/jobs/job/word-count").json()
    assert body["word_counts"] == {"new": 2}
    detail = body["shard_detail"][0]
    assert detail["generation"] == 1
    assert detail["path"] == revised["path"]


def test_crash_between_parking_and_switch_restores_old_generation(env):
    """A crash after parking but before the manifest switch must not lose data."""
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.store import Store

    client = env["client"]
    info = _submit(client, "job", "exec-a", "old old", 0)
    # Simulate the interrupted revision: move the live file to the retired
    # area and leave the manifest still naming generation 0 at its old path.
    retired_root = os.path.join(env["base"], "state", "retired", "job")
    os.makedirs(retired_root, exist_ok=True)
    parked = os.path.join(retired_root, "shard-0.gen-0.wc.json")
    os.rename(info["path"], parked)
    assert not os.path.exists(info["path"])

    restarted = Store(env["cfg"])
    with TestClient(create_app(restarted)) as new_client:
        body = new_client.get("/jobs/job/word-count").json()
    assert body["word_counts"] == {"old": 2}
    assert body["shard_detail"][0]["generation"] == 0
    # The parked copy was moved back, not deleted.
    assert os.path.exists(info["path"])
    assert not os.path.exists(parked)


def test_unreferenced_parked_generation_is_cleaned_on_restart(env):
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.store import Store

    client = env["client"]
    _submit(client, "job", "exec-a", "old", 0)
    assert _revise(client, "job", 0, "new").status_code == 200
    # Drop an orphan from a hypothetical earlier crash.
    retired_root = os.path.join(env["base"], "state", "retired", "job")
    os.makedirs(retired_root, exist_ok=True)
    orphan = os.path.join(retired_root, "shard-0.gen-9.wc.json")
    with open(orphan, "w") as fh:
        fh.write("{}")

    restarted = Store(env["cfg"])
    with TestClient(create_app(restarted)) as new_client:
        body = new_client.get("/jobs/job/word-count").json()
    assert body["word_counts"] == {"new": 1}
    assert not os.path.exists(orphan)
