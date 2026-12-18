import json
from datetime import datetime, timezone

import pytest

from src.contracts_validator import (BatchRejectedError, SchemaDriftError, load_contract, read_jsonl,
                                     validate_batch, validate_file, validate_records)

UTC = timezone.utc
PERF = load_contract("campaign_performance_v1.yaml")
EVENTS = load_contract("content_workflow_events_v1.yaml")
CAMPAIGNS = load_contract("campaigns_v1.yaml")
REF = datetime(2026, 12, 4, tzinfo=UTC)
# Single-row tests would trip the 5% file-rejection limit, so row-level tests switch it off.
PERF_NO_LIMIT = {**PERF, "batch_rules": {**PERF["batch_rules"], "max_quarantine_fraction": None}}


def manifest(batches_dir, batch):
    return json.loads((batches_dir / batch / "_manifest.json").read_text())


def write_csv(tmp_path, header, rows):
    p = tmp_path / "f.csv"
    p.write_text("\n".join([",".join(header)] + [",".join(map(str, r)) for r in rows]) + "\n")
    return p


PERF_HEADER = ["record_id", "tenant_id", "campaign_id", "metric_date", "impressions", "clicks",
               "conversions", "spend_usd", "currency", "updated_at"]


def perf(rid="prf_cmp_101_20261101", clicks=10, spend="5.00", updated="2026-11-02T06:00:00Z", tenant="client_alpha"):
    return [rid, tenant, "cmp_101", "2026-11-01", 1000, clicks, 1, spend, "USD", updated]


# --- every injected defect is caught with the expected code and count -------------------------
def test_batch_001_quarantine_matches_injected_defects(batches_dir):
    res = validate_batch(batches_dir / "batch_001_initial")
    injected = manifest(batches_dir, "batch_001_initial")["injected_defects"]

    p = res["performance"]
    assert p.quarantine_counts == {"NEGATIVE_SPEND": injected["performance"]["NEGATIVE_SPEND"],
                                   "CLICKS_GT_IMPRESSIONS": injected["performance"]["CLICKS_GT_IMPRESSIONS"]}
    assert p.exact_duplicates_dropped == injected["performance"]["DUPLICATE_RECORD_ID"]

    e = res["workflow_events"]
    assert e.quarantine_counts == {"MALFORMED_JSON": injected["workflow_events"]["MALFORMED_JSON"],
                                   "MISSING_CAMPAIGN_ID": injected["workflow_events"]["MISSING_CAMPAIGN_ID"]}
    assert e.exact_duplicates_dropped == injected["workflow_events"]["DUPLICATE_EVENT_ID"]

    c = res["campaigns"]
    assert c.quarantine_counts == {"NULL_REQUIRED_VALUE": injected["campaigns"]["BUDGET_NULL"]}
    assert c.normalized["STATUS_CASING_DRIFT"] == injected["campaigns"]["STATUS_CASING_DRIFT"]
    assert {r["status"] for r in c.accepted} <= {"active", "paused", "completed", "draft"}


def test_batch_002_future_events_and_version_conflicts(batches_dir):
    res = validate_batch(batches_dir / "batch_002_incremental")
    injected = manifest(batches_dir, "batch_002_incremental")["injected_defects"]
    assert res["workflow_events"].quarantine_counts["FUTURE_EVENT_TS"] == injected["workflow_events"]["FUTURE_EVENT_TS"]
    assert res["performance"].superseded_versions_dropped == injected["performance"]["IN_BATCH_VERSION_CONFLICT"]


# --- schema drift --------------------------------------------------------------------------------
def test_additive_column_is_logged_not_fatal(batches_dir):
    res = validate_batch(batches_dir / "batch_003_late_and_drift")["performance"]
    assert [d["column"] for d in res.drift] == ["utm_partner"]
    assert not res.quarantined
    assert all("utm_partner" in r for r in res.accepted)


def test_missing_required_column_rejects_file(tmp_path):
    header = [c for c in PERF_HEADER if c != "spend_usd"]
    row = [v for c, v in zip(PERF_HEADER, perf()) if c != "spend_usd"]
    with pytest.raises(SchemaDriftError, match="spend_usd"):
        validate_file(write_csv(tmp_path, header, [row]), PERF, REF)


def test_undeclared_column_fails_when_policy_is_strict(tmp_path):
    strict = {**PERF, "schema_evolution": {**PERF["schema_evolution"], "additive_optional_column": "fail_batch"}}
    with pytest.raises(SchemaDriftError, match="utm_partner"):
        validate_file(write_csv(tmp_path, PERF_HEADER + ["utm_partner"], [perf() + ["meta"]]), strict, REF)


# --- row rules -------------------------------------------------------------------------------------
def test_bad_enum_is_quarantined(tmp_path):
    res = validate_file(write_csv(tmp_path, PERF_HEADER, [perf(tenant="client_delta")]), PERF_NO_LIMIT, REF)
    assert res.quarantine_counts == {"INVALID_ENUM": 1}
    assert "client_delta" in res.quarantined[0]["raw_payload"]


def test_bad_type_is_quarantined_with_raw_payload(tmp_path):
    res = validate_file(write_csv(tmp_path, PERF_HEADER, [perf(clicks="ten")]), PERF_NO_LIMIT, REF)
    q = res.quarantined[0]
    assert q["error_code"] == "INVALID_TYPE" and "clicks" in q["error_detail"]
    assert q["source_line"] == 2


def test_offset_timestamps_are_normalized_to_utc(tmp_path):
    base = {"tenant_id": "client_alpha", "asset_id": "ast_101_00", "campaign_id": "cmp_101", "stage": "review",
            "actor_email": "a@agency.example",
            "metadata": {"reviewer_role": None, "revision_count": 0, "tags": [], "qa_status": "pending"}}
    lines = [json.dumps({**base, "event_id": "evt_00000000000a", "event_ts": "2026-11-03T14:22:05Z"}),
             json.dumps({**base, "event_id": "evt_00000000000b", "event_ts": "2026-11-03T09:22:05-05:00"})]
    p = tmp_path / "e.jsonl"
    p.write_text("\n".join(lines) + "\n")
    res = validate_records(read_jsonl(p), EVENTS, reference_time=REF)
    a, b = res.accepted
    assert a["event_ts"] == b["event_ts"] == datetime(2026, 11, 3, 14, 22, 5, tzinfo=UTC)
    assert res.normalized["TIMESTAMP_OFFSET_TO_UTC"] == 1


# --- keys and thresholds -----------------------------------------------------------------------------
def test_same_key_keeps_latest_version(tmp_path):
    rows = [perf(spend="9.00", updated="2026-11-02T09:00:00Z"), perf(spend="5.00", updated="2026-11-02T06:00:00Z")]
    res = validate_file(write_csv(tmp_path, PERF_HEADER, rows), PERF, REF)
    assert len(res.accepted) == 1 and res.accepted[0]["spend_usd"] == 9.0
    assert res.superseded_versions_dropped == 1


def test_quarantine_above_threshold_rejects_batch(tmp_path):
    rows = [perf(rid=f"prf_cmp_101_202611{d:02d}", spend="-1.00") for d in range(1, 11)]
    with pytest.raises(BatchRejectedError):
        validate_file(write_csv(tmp_path, PERF_HEADER, rows), PERF, REF)
