"""Upgrade replay for snapshots accepted before the MindIE-SD publication gate."""
import json
import time
from contextlib import closing

import pytest

from graded_fixture import unit
from mindie_knowledge.graded.feed import load_snapshot
from mindie_knowledge.graded.index import RoutingIndex
from mindie_knowledge.loop.feed import Feed
from mindie_knowledge.loop.store import Store
from test_graded_feed import commit, publish, unit_files


def test_upgrade_withdraws_invalid_legacy_snapshot_and_recovers(tmp_path):
    value = unit("unit-upgrade")
    remote, bad = publish(tmp_path, unit_files(value), domain="mindie-sd")
    config = dict(repository="org/knowledge", ref="main", domain="mindie-sd", url=str(remote))
    with closing(Store(tmp_path / "store", "mindie-sd")) as store:
        feed = Feed(store, config)
        # The old reader rebuilt a missing derived manifest and installed these
        # real Git bytes. Seed exactly its old receipt and catalog contract.
        snapshot = load_snapshot(remote, bad, staging=tmp_path / "legacy-cache")
        store.graded.install_feed(snapshot.units, feed_ident=feed.ident,
                                  source_revision=bad, files=snapshot.files)
        store.feed_set("feed:" + feed.ident, dict(status="synced", commit=bad,
                       contract_schema="mindie-publication-contract/2", entries=1))
        feed._clone(time.monotonic() + 30)

    with closing(Store(tmp_path / "store", "mindie-sd")) as store:
        feed = Feed(store, config)
        receipt = feed.sync()
        assert receipt["status"] == "invalid"
        assert receipt["retained_commit"] is None
        assert receipt["invalidated_commit"] == bad
        assert feed.read_availability()["status"] == "unavailable"
        assert store.query("graph capture", include_unknown=True)["results"] == []
        for force in (False, True):
            retry = feed.sync(force=force)
            assert retry["status"] == "invalid" and retry["retained_commit"] is None
        assert store.feed_get("published-commit")["commit"] is None

        index = RoutingIndex([value])
        manifest = {**index.manifest(), "id_path": {value.id: value.path},
                    "closure": {value.id: list(index.closure[value.id])}}
        path = remote / "index/routing-manifest.json"
        path.parent.mkdir()
        path.write_text(json.dumps(manifest) + "\n", encoding="utf-8")
        good = commit(remote, "restore required routing manifest")
        assert feed.sync()["commit"] == good
        assert feed.sync()["status"] == "unchanged"
        assert feed.read_availability()["status"] == "ready"
        assert {row["id"] for row in store.query("graph capture", include_unknown=True)["results"]} == {value.id}


def test_upgrade_revalidates_and_keeps_valid_legacy_snapshot(tmp_path):
    value = unit("unit-upgrade-valid")
    index = RoutingIndex([value])
    manifest = {**index.manifest(), "id_path": {value.id: value.path},
                "closure": {value.id: list(index.closure[value.id])}}
    remote, good = publish(tmp_path, {**unit_files(value),
                           "index/routing-manifest.json": json.dumps(manifest) + "\n"}, domain="mindie-sd")
    with closing(Store(tmp_path / "store", "mindie-sd")) as store:
        feed = Feed(store, dict(repository="org/knowledge", ref="main", domain="mindie-sd", url=str(remote)))
        assert feed.sync()["commit"] == good
        receipt = store.feed_get("feed:" + feed.ident)
        receipt.pop("validation_policy", None)
        store.feed_set("feed:" + feed.ident, receipt)
        assert feed.sync()["validation_policy"] == "mindie-sd-routing-manifest/1"
        assert feed.sync()["status"] == "unchanged"
        assert feed.read_availability()["retained_commit"] == good


@pytest.mark.parametrize("valid_active", [False, True])
def test_upgrade_checks_active_snapshot_when_remote_has_advanced(tmp_path, valid_active):
    value = unit("unit-advanced")
    index = RoutingIndex([value])
    manifest = {**index.manifest(), "id_path": {value.id: value.path},
                "closure": {value.id: list(index.closure[value.id])}}
    files = unit_files(value)
    if valid_active:
        files["index/routing-manifest.json"] = json.dumps(manifest) + "\n"
    remote, active = publish(tmp_path, files, domain="mindie-sd")
    config = dict(repository="org/knowledge", ref="main", domain="mindie-sd", url=str(remote))
    with closing(Store(tmp_path / "store", "mindie-sd")) as store:
        feed = Feed(store, config)
        snapshot = load_snapshot(remote, active, staging=tmp_path / "legacy-cache")
        store.graded.install_feed(snapshot.units, feed_ident=feed.ident,
                                  source_revision=active, files=snapshot.files)
        store.feed_set("feed:" + feed.ident, dict(status="synced", commit=active,
                       contract_schema="mindie-publication-contract/2", entries=1))
        # A legacy feed clone still retains A; the remote now advertises bad B.
        feed._clone(time.monotonic() + 30)
        path = remote / "index/routing-manifest.json"
        if path.exists():
            path.unlink()
        (remote / "README.md").write_text("Another bad publication\n", encoding="utf-8")
        bad = commit(remote, "advance to another missing-manifest snapshot")
        result = feed.sync()
        assert result["status"] == "invalid" and result["commit"] == bad
        assert result["retained_commit"] == (active if valid_active else None)
        ids = {row["id"] for row in store.query("graph capture", include_unknown=True)["results"]}
        assert ids == ({value.id} if valid_active else set())


def test_upgrade_revalidates_before_remote_discovery_backoff(tmp_path):
    value = unit("unit-backoff")
    remote, bad = publish(tmp_path, unit_files(value), domain="mindie-sd")
    with closing(Store(tmp_path / "store", "mindie-sd")) as store:
        feed = Feed(store, dict(repository="org/knowledge", ref="main", domain="mindie-sd", url=str(remote)))
        feed._clone(time.monotonic() + 30)
        snapshot = load_snapshot(remote, bad, staging=tmp_path / "legacy-cache")
        store.graded.install_feed(snapshot.units, feed_ident=feed.ident,
                                  source_revision=bad, files=snapshot.files)
        store.feed_set("feed:" + feed.ident, dict(status="synced", commit=bad,
                       contract_schema="mindie-publication-contract/2", entries=1))
        store.feed_set("feed-discovery:" + feed.ident,
                       dict(failures=3, next_check=time.time() + 3600))
        result = feed.sync()
        assert result["status"] == "deferred" and result["retained_commit"] is None
        assert feed.read_availability()["status"] == "unavailable"
        assert store.feed_get("feed:" + feed.ident)["invalidated_commit"] == bad
        assert store.query("graph capture", include_unknown=True)["results"] == []
