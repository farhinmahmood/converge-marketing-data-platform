"""Replaying every batch through validate -> lineage -> MERGE twice must change nothing the second time."""
from datetime import datetime, timezone

from src.contracts_validator import validate_batch
from src.lineage import add_lineage, merge, record_hash

BATCHES = ["batch_001_initial", "batch_002_incremental", "batch_003_late_and_drift", "batch_004_backfill_fix"]
KEY = ("tenant_id", "source_record_id")
INGESTED = datetime(2026, 12, 5, tzinfo=timezone.utc)


def load_performance(batches_dir):
    """Run all four batches into an in-memory target; return (target, per-batch stats)."""
    target, stats = {}, []
    for b in BATCHES:
        rows = [add_lineage(r, source_system="ads_export", source_record_id=r["record_id"], batch_id=b,
                            ingested_at=INGESTED, version="test", hash_exclude={"updated_at"})
                for r in validate_batch(batches_dir / b)["performance"].accepted]
        stats.append(merge(target, rows, KEY))
    return target, stats


def test_second_full_replay_is_a_no_op(batches_dir):
    target, _ = load_performance(batches_dir)
    snapshot = {k: v["record_hash"] for k, v in target.items()}
    for b in BATCHES:  # replay everything again into the same target
        rows = [add_lineage(r, source_system="ads_export", source_record_id=r["record_id"], batch_id=b,
                            ingested_at=INGESTED, version="test", hash_exclude={"updated_at"})
                for r in validate_batch(batches_dir / b)["performance"].accepted]
        s = merge(target, rows, KEY)
        assert s["inserted"] == 0 and s["updated"] == 0, (b, s)
    assert {k: v["record_hash"] for k, v in target.items()} == snapshot


def test_late_rows_insert_restatements_update_stale_replays_ignored(batches_dir):
    target, stats = load_performance(batches_dir)
    b3 = stats[2]
    # batch 3: 30 late new keys + the new day are inserts; 200 restatements update; 15 stale replays do not.
    assert b3["updated"] == 200
    assert b3["unchanged_or_stale"] == 15
    # batch 4: corrected versions of every row quarantined in batches 1-2 arrive as inserts.
    assert stats[3]["updated"] == 0
    assert all(v["spend_usd"] >= 0 and v["clicks"] <= v["impressions"] for v in target.values())


def test_no_duplicate_keys_in_target(batches_dir):
    target, _ = load_performance(batches_dir)
    keys = [(v["tenant_id"], v["source_record_id"]) for v in target.values()]
    assert len(keys) == len(set(keys))


def test_record_hash_ignores_lineage_and_watermark():
    row = {"record_id": "r1", "spend_usd": 1.0, "updated_at": "2026-12-01T00:00:00Z"}
    a = record_hash(row, {"updated_at"})
    b = record_hash({**row, "updated_at": "2026-12-02T00:00:00Z", "batch_id": "x"}, {"updated_at"})
    assert a == b
    assert a != record_hash({**row, "spend_usd": 2.0}, {"updated_at"})
