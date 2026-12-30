"""Tests for ParamSnapshot hashing, diffing, and baseline validation."""

from __future__ import annotations

from core.models import Instance, ParamSnapshot
from core.store import check_param_baseline, diff_param_snapshots


def _inst(role: str = "primary") -> Instance:
    return Instance(
        id="db-1",
        engine="mysql",
        version="5.7",
        role=role,
        semi_sync=False,
        env="prod",
        biz="user",
        host="10.0.0.1",
        port=3306,
        prom_mysql_instance="10.0.0.1:9104",
        prom_node_instance="10.0.0.1:9100",
    )


def test_param_snapshot_hash_stability_and_diff():
    s1 = ParamSnapshot.from_dict("db-1", {"b": "2", "a": "1"})
    s2 = ParamSnapshot.from_dict("db-1", {"a": "1", "b": "2"})
    assert s1.params_hash == s2.params_hash
    assert diff_param_snapshots(s1, s2) == []

    s3 = ParamSnapshot.from_dict("db-1", {"a": "1", "b": "0"})
    diffs = diff_param_snapshots(s1, s3)
    assert len(diffs) == 1
    assert diffs[0].name == "b"
    assert diffs[0].old_val == "2"
    assert diffs[0].new_val == "0"


def test_baseline_check_normalizes_57_tx_isolation_and_booleans():
    baseline_cfg = {
        "global": {
            "sync_binlog": {"expected": "1"},
            "gtid_mode": {"expected": "ON"},
            "max_connections": {"min": 500},
            "long_query_time": {"max": 2.0},
            "transaction_isolation": {"in": ["REPEATABLE-READ", "READ-COMMITTED"]},
        },
        "by_role": {
            "replica": {"super_read_only": {"expected": "ON"}},
        },
    }

    snap = ParamSnapshot.from_dict(
        "db-1",
        {
            "sync_binlog": "0",
            "gtid_mode": "1",  # matches "ON"
            "max_connections": "300",  # below min
            "long_query_time": "1.0",  # ok
            "tx_isolation": "SERIALIZABLE",  # 5.7 alias normalized to transaction_isolation
            "super_read_only": "OFF",  # replica violation
        },
    )
    findings = check_param_baseline(_inst(role="replica"), snap, baseline_cfg)
    violated_params = {f.details["param"] for f in findings}
    assert violated_params == {"sync_binlog", "max_connections", "transaction_isolation", "super_read_only"}
