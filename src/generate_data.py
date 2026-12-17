"""Generate deterministic synthetic source batches for the marketing data platform.

Four batch drops are written under --out (default data/batches), each laid out the way
it will sit in S3 (Hive-style ingest_date partitions):

    <out>/<batch_id>/<feed>/ingest_date=YYYY-MM-DD/<file>
    <out>/<batch_id>/_manifest.json      row counts, file checksums, injected defect counts

Feeds: campaigns (CSV), performance (CSV), workflow_events (nested JSONL),
campaign_briefs (markdown + manifest.jsonl).

Every defect is injected on purpose and counted in the manifest, so the validator and the
dbt tests can later be checked against exact expected numbers. Same seed -> same bytes.

Usage:
    python -m src.generate_data                 # seed 42 -> data/batches
    python -m src.generate_data --seed 7 --out /tmp/batches
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import random
import shutil
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

try:
    from src import __version__
except ImportError:  # run as a plain script
    __version__ = "0.1.0"

UTC = timezone.utc

TENANTS = ["client_alpha", "client_beta", "client_gamma"]
TENANT_DOMAINS = {
    "client_alpha": "alpha-brands.example",
    "client_beta": "beta-retail.example",
    "client_gamma": "gamma-health.example",
}
AGENCY_DOMAIN = "agency.example"
CHANNELS = ["paid_social", "paid_search", "email", "display", "video", "influencer"]
REGIONS = ["NA", "EMEA", "APAC", "LATAM"]
REGION_WEIGHTS = [0.5, 0.25, 0.15, 0.10]
REVIEWER_ROLES = ["account_director", "brand_lead", "legal", "creative_director"]
TAGS = ["social", "video", "holiday", "b2b", "retargeting", "launch", "evergreen", "localized"]
FIRST = ["ava", "ben", "chloe", "dev", "elena", "farid", "grace", "hiro", "imani", "jonas",
         "kira", "luis", "maya", "noah", "omar", "priya", "quinn", "rosa", "sam", "tara"]
LAST = ["adams", "baker", "chen", "diaz", "evans", "fischer", "garcia", "hughes", "ito", "jones",
        "khan", "lopez", "moore", "nguyen", "ortiz", "patel", "reyes", "smith", "tan", "walsh"]

CAMPAIGNS_PER_TENANT = 130
DRAFTS_PER_TENANT = 5
HISTORY_START = date(2026, 4, 1)
LAST_START = date(2026, 11, 15)

# (batch_id, ingest_date). Batch k carries performance for metric_date = ingest_date - 1 day
# (batch 1 carries all history up to 2026-11-30) and workflow events up to ingest_date 00:00 UTC.
BATCHES = [
    ("batch_001_initial", date(2026, 12, 1)),
    ("batch_002_incremental", date(2026, 12, 2)),
    ("batch_003_late_and_drift", date(2026, 12, 3)),
    ("batch_004_backfill_fix", date(2026, 12, 4)),
]
B1, B2, B3, B4 = (b for b, _ in BATCHES)
INGEST = dict(BATCHES)
DRIFT_BATCHES = {B3, B4}  # performance files gain the optional utm_partner column

CHANNEL_PROFILE = {  # base daily impressions, CTR range, CVR range, CPM range (USD)
    "paid_social": (40_000, (0.008, 0.02), (0.02, 0.05), (6, 12)),
    "paid_search": (12_000, (0.03, 0.07), (0.04, 0.09), (15, 30)),
    "email": (25_000, (0.02, 0.05), (0.02, 0.06), (1, 3)),
    "display": (80_000, (0.002, 0.006), (0.01, 0.03), (2, 6)),
    "video": (30_000, (0.004, 0.01), (0.01, 0.03), (10, 22)),
    "influencer": (20_000, (0.01, 0.03), (0.02, 0.05), (8, 18)),
}
REVIEW_HOURS = {"client_alpha": (4, 48), "client_beta": (8, 72), "client_gamma": (24, 168)}
REVISION_PROB = {"client_alpha": 0.25, "client_beta": 0.35, "client_gamma": 0.5}

CAMPAIGN_COLS = ["campaign_id", "tenant_id", "channel", "owner_email", "budget_usd", "status",
                 "start_date", "end_date", "updated_at"]
PERF_COLS = ["record_id", "tenant_id", "campaign_id", "metric_date", "impressions", "clicks",
             "conversions", "spend_usd", "currency", "updated_at"]
PARTNERS = ["meta", "google", "tiktok", "linkedin", "pinterest", ""]


# ----------------------------------------------------------------------------- helpers
def ts_z(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def ts_offset(dt: datetime, hours: float) -> str:
    return dt.astimezone(timezone(timedelta(hours=hours))).isoformat(timespec="seconds")


def at(d: date, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(d.year, d.month, d.day, hour, minute, tzinfo=UTC)


def midnight(d: date) -> datetime:
    return at(d)


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


@dataclass
class Campaign:
    campaign_id: str
    tenant_id: str
    channel: str
    owner_email: str
    budget_usd: float
    start: date
    end: date
    region: str
    is_draft: bool
    pauses: bool

    def status_on(self, d: date) -> str:
        if self.is_draft or self.start > d:
            return "draft"
        if self.end < d:
            return "completed"
        return "paused" if self.pauses else "active"


class BatchOut:
    """Rows + defect counts for one batch, keyed by feed."""

    def __init__(self, batch_id: str):
        self.batch_id = batch_id
        self.ingest_date = INGEST[batch_id]
        self.campaigns: list[dict] = []
        self.performance: list[dict] = []
        self.workflow_lines: list[str] = []
        self.briefs: list[tuple[dict, str]] = []  # (manifest row without file hash, text)
        self.defects: dict[str, Counter] = {f: Counter() for f in
                                            ("campaigns", "performance", "workflow_events", "campaign_briefs")}


# ----------------------------------------------------------------------------- campaigns
def build_campaigns(rng: random.Random) -> list[Campaign]:
    out = []
    for tenant in TENANTS:
        for i in range(CAMPAIGNS_PER_TENANT):
            num = 100 + len(out)
            is_draft = i < DRAFTS_PER_TENANT
            if is_draft:
                start = date(2026, 12, 15) + timedelta(days=rng.randint(0, 20))
                end = start + timedelta(days=60)
            else:
                start = HISTORY_START + timedelta(days=rng.randint(0, (LAST_START - HISTORY_START).days))
                end = start + timedelta(days=rng.randint(45, 200))
            out.append(Campaign(
                campaign_id=f"cmp_{num:03d}",
                tenant_id=tenant,
                channel=rng.choice(CHANNELS),
                owner_email=f"{rng.choice(FIRST)}.{rng.choice(LAST)}@{TENANT_DOMAINS[tenant]}",
                budget_usd=round(rng.uniform(5_000, 150_000), -2),
                start=start,
                end=end,
                region=rng.choices(REGIONS, REGION_WEIGHTS)[0],
                is_draft=is_draft,
                pauses=(not is_draft) and rng.random() < 0.08,
            ))
    return out


def campaign_row(c: Campaign, status: str, updated_at: datetime, budget: float | None) -> dict:
    return {
        "campaign_id": c.campaign_id, "tenant_id": c.tenant_id, "channel": c.channel,
        "owner_email": c.owner_email, "budget_usd": "" if budget is None else f"{budget:.2f}",
        "status": status, "start_date": c.start.isoformat(), "end_date": c.end.isoformat(),
        "updated_at": ts_z(updated_at),
    }


def gen_campaign_feed(rng, campaigns, out: dict[str, BatchOut]):
    budgets = {c.campaign_id: c.budget_usd for c in campaigns}
    status = {c.campaign_id: c.status_on(date(2026, 11, 30)) for c in campaigns}
    b1 = out[B1]

    # Batch 1: full snapshot, with casing drift and one null budget.
    null_budget = rng.choice([c for c in campaigns if not c.is_draft])
    for c in campaigns:
        s = status[c.campaign_id]
        if rng.random() < 0.12:
            s = s.capitalize() if rng.random() < 0.5 else s.upper()
            b1.defects["campaigns"]["STATUS_CASING_DRIFT"] += 1
        budget = None if c is null_budget else budgets[c.campaign_id]
        upd = at(date(2026, 11, 30), 20) + timedelta(minutes=rng.randint(0, 180))
        b1.campaigns.append(campaign_row(c, s, upd, budget))
    b1.defects["campaigns"]["BUDGET_NULL"] += 1

    # Batches 2-4: status transitions that happen on each metric day.
    for bid, ingest in BATCHES[1:]:
        day = ingest - timedelta(days=1)
        for c in campaigns:
            new = c.status_on(day)
            if new != status[c.campaign_id]:
                status[c.campaign_id] = new
                out[bid].campaigns.append(campaign_row(c, new, at(day, 21), budgets[c.campaign_id]))
                out[bid].defects["campaigns"]["STATUS_TRANSITION"] += 1

    # Batch 2: budget changes, unchanged re-sends and stale replays.
    b2 = out[B2]
    active = [c for c in campaigns if status[c.campaign_id] == "active" and c is not null_budget]
    for c in rng.sample(active, 8):
        budgets[c.campaign_id] = round(budgets[c.campaign_id] * 1.2, -2)
        b2.campaigns.append(campaign_row(c, status[c.campaign_id], at(date(2026, 12, 1), 19), budgets[c.campaign_id]))
        b2.defects["campaigns"]["BUDGET_UPDATE"] += 1
    for row in rng.sample([r for r in b1.campaigns if r["budget_usd"] and r["status"].islower()], 5):
        b2.campaigns.append(dict(row))  # byte-identical re-send: MERGE must be a no-op
        b2.defects["campaigns"]["UNCHANGED_RESEND"] += 1
    for c in rng.sample(active, 3):
        row = campaign_row(c, "paused", at(date(2026, 11, 20), 9), budgets[c.campaign_id] / 2)
        b2.campaigns.append(row)  # older updated_at with different values: MERGE must ignore
        b2.defects["campaigns"]["STALE_REPLAY"] += 1

    # Batch 4: fix for the null budget.
    out[B4].campaigns.append(campaign_row(null_budget, status[null_budget.campaign_id],
                                          at(date(2026, 12, 3), 10), budgets[null_budget.campaign_id]))
    out[B4].defects["campaigns"]["BACKFILL_CORRECTION"] += 1
    return {"null_budget_campaign_id": null_budget.campaign_id}


# ----------------------------------------------------------------------------- performance
def perf_metrics(seed: int, c: Campaign, d: date) -> dict:
    r = random.Random(f"{seed}|{c.campaign_id}|{d.isoformat()}")
    base, ctr, cvr, cpm = CHANNEL_PROFILE[c.channel]
    weekday = 0.8 if d.weekday() >= 5 else 1.05
    impressions = int(base * weekday * r.uniform(0.6, 1.4))
    clicks = int(impressions * r.uniform(*ctr))
    conversions = int(clicks * r.uniform(*cvr))
    spend = round(impressions / 1000 * r.uniform(*cpm), 2)
    return {"impressions": impressions, "clicks": clicks, "conversions": conversions, "spend_usd": spend}


def perf_row(c: Campaign, d: date, m: dict, updated_at: datetime, partner: str | None = None) -> dict:
    row = {
        "record_id": f"prf_{c.campaign_id}_{d:%Y%m%d}", "tenant_id": c.tenant_id,
        "campaign_id": c.campaign_id, "metric_date": d.isoformat(),
        "impressions": m["impressions"], "clicks": m["clicks"], "conversions": m["conversions"],
        "spend_usd": f"{m['spend_usd']:.2f}", "currency": "USD", "updated_at": ts_z(updated_at),
    }
    if partner is not None:
        row["utm_partner"] = partner
    return row


def gen_performance_feed(rng, seed, campaigns, out: dict[str, BatchOut]):
    live = [c for c in campaigns if not c.is_draft]
    b1, b2, b3, b4 = (out[b] for b in (B1, B2, B3, B4))

    def lag(d: date) -> datetime:
        return at(d + timedelta(days=1), 6) + timedelta(minutes=rng.randint(0, 90))

    # Batch 1: all history through 2026-11-30, minus 30 rows withheld to arrive late in batch 3.
    history = []
    for c in live:
        for d in daterange(c.start, min(c.end, date(2026, 11, 30))):
            history.append((c, d))
    nov = [i for i, (_, d) in enumerate(history) if date(2026, 11, 1) <= d <= date(2026, 11, 28)]
    withheld_idx = set(rng.sample(nov, 30))
    withheld = [history[i] for i in sorted(withheld_idx)]
    rows = [perf_row(c, d, perf_metrics(seed, c, d), lag(d))
            for i, (c, d) in enumerate(history) if i not in withheld_idx]
    by_id = {r["record_id"]: (c, d) for r, (c, d) in
             zip(rows, [h for i, h in enumerate(history) if i not in withheld_idx])}

    picks = rng.sample(range(len(rows)), 15 + 12 + 40 + 200 + 15)
    neg, cgi, dup, restate, stale = (picks[:15], picks[15:27], picks[27:67], picks[67:267], picks[267:])
    bad_ids = []
    for i in neg:
        rows[i]["spend_usd"] = f"{-float(rows[i]['spend_usd']):.2f}"
        bad_ids.append(rows[i]["record_id"])
    for i in cgi:
        rows[i]["clicks"] = rows[i]["impressions"] + rng.randint(1, 500)
        bad_ids.append(rows[i]["record_id"])
    b1.defects["performance"]["NEGATIVE_SPEND"] += len(neg)
    b1.defects["performance"]["CLICKS_GT_IMPRESSIONS"] += len(cgi)
    b1.defects["performance"]["WITHHELD_FOR_LATE_ARRIVAL"] += len(withheld)
    restate_rows = [dict(rows[i]) for i in restate]
    stale_rows = [dict(rows[i]) for i in stale]
    dups = [dict(rows[i]) for i in dup]
    for r in dups:
        rows.insert(rng.randint(0, len(rows)), r)
    b1.defects["performance"]["DUPLICATE_RECORD_ID"] += len(dups)
    b1.performance = rows

    # Batches 2-4: the next metric day for every campaign live that day.
    for bid, ingest in BATCHES[1:]:
        d = ingest - timedelta(days=1)
        drift = bid in DRIFT_BATCHES
        for c in live:
            if c.start <= d <= c.end:
                row = perf_row(c, d, perf_metrics(seed, c, d), lag(d), rng.choice(PARTNERS) if drift else None)
                out[bid].performance.append(row)
                by_id[row["record_id"]] = (c, d)
        if drift:
            out[bid].defects["performance"]["SCHEMA_DRIFT_NEW_COLUMN:utm_partner"] += 1

    # Batch 2: two negative spends and five in-batch version conflicts (same key, two updated_at).
    for r in rng.sample(b2.performance, 2):
        r["spend_usd"] = f"{-float(r['spend_usd']):.2f}"
        bad_ids.append(r["record_id"])
    b2.defects["performance"]["NEGATIVE_SPEND"] += 2
    for r in rng.sample([r for r in b2.performance if not r["spend_usd"].startswith("-")], 5):
        older = dict(r)
        older["updated_at"] = ts_z(datetime.fromisoformat(r["updated_at"].replace("Z", "+00:00")) - timedelta(hours=3))
        older["spend_usd"] = f"{float(r['spend_usd']) * 0.9:.2f}"
        b2.performance.append(older)
    b2.defects["performance"]["IN_BATCH_VERSION_CONFLICT"] += 5

    # Batch 3: late rows (new keys), restatements (newer updated_at) and stale replays (older).
    for c, d in withheld:
        b3.performance.append(perf_row(c, d, perf_metrics(seed, c, d), at(date(2026, 12, 2), 7), ""))
    b3.defects["performance"]["LATE_ARRIVING_NEW"] += len(withheld)
    for r in restate_rows:
        r["conversions"] = min(int(r["clicks"]), int(r["conversions"]) + rng.randint(1, 5))
        r["updated_at"] = ts_z(at(date(2026, 12, 2), 7, 30))
        r["utm_partner"] = ""
        b3.performance.append(r)
    b3.defects["performance"]["LATE_RESTATEMENT"] += len(restate_rows)
    for r in stale_rows:
        r["spend_usd"] = f"{float(r['spend_usd']) * 0.5:.2f}"
        r["updated_at"] = ts_z(datetime.fromisoformat(r["updated_at"].replace("Z", "+00:00")) - timedelta(days=3))
        r["utm_partner"] = ""
        b3.performance.append(r)
    b3.defects["performance"]["STALE_REPLAY"] += len(stale_rows)

    # Batch 4: corrected versions of every row quarantined in batches 1-2.
    for rid in bad_ids:
        c, d = by_id[rid]
        b4.performance.append(perf_row(c, d, perf_metrics(seed, c, d), at(date(2026, 12, 3), 10), ""))
    b4.defects["performance"]["BACKFILL_CORRECTION"] += len(bad_ids)
    return {"quarantine_expected_record_ids": sorted(bad_ids)}


# ----------------------------------------------------------------------------- workflow events
def gen_workflow_feed(rng, campaigns, out: dict[str, BatchOut]):
    horizon = midnight(INGEST[B4])
    staff = [f"{f}.{l}@{AGENCY_DOMAIN}" for f in FIRST[:10] for l in LAST[:3]]
    events = []  # dicts with a private "_dt" key
    for c in campaigns:
        for k in range(rng.randint(4, 10)):
            asset_id = f"ast_{c.campaign_id[4:]}_{k:02d}"
            if c.is_draft:
                lo, hi = midnight(date(2026, 11, 20)), midnight(date(2026, 12, 3))
            else:
                lo = midnight(c.start - timedelta(days=21))
                hi = min(midnight(c.end), midnight(date(2026, 12, 3)))
            t = lo + timedelta(seconds=rng.randint(0, int((hi - lo).total_seconds())))
            tags = rng.sample(TAGS, rng.randint(1, 3))
            rev = 0
            seq = []

            def emit(stage, qa, role=None, actor=None):
                seq.append((stage, t, qa, role, actor or rng.choice(staff), rev))

            emit("intake", "not_applicable")
            t += timedelta(hours=rng.uniform(2, 24))
            emit("draft", "pending")
            while True:
                t += timedelta(hours=rng.uniform(4, 72))
                emit("review", "pending")
                t += timedelta(hours=rng.uniform(*REVIEW_HOURS[c.tenant_id]))
                role = rng.choice(REVIEWER_ROLES)
                reviewer = (f"{rng.choice(FIRST)}.{rng.choice(LAST)}@{TENANT_DOMAINS[c.tenant_id]}"
                            if role == "brand_lead" else rng.choice(staff))
                if rev < 3 and rng.random() < REVISION_PROB[c.tenant_id]:
                    rev += 1
                    emit("draft", "fail", role, reviewer)
                    continue
                emit("approved", "pass", role, reviewer)
                break
            t += timedelta(hours=rng.uniform(1, 48))
            emit("published", "not_applicable")

            for n, (stage, dt, qa, role, actor, rc) in enumerate(seq):
                if dt >= horizon:
                    break  # has not happened yet as of the last batch
                events.append({
                    "event_id": "evt_" + hashlib.sha1(f"{asset_id}|{n}".encode()).hexdigest()[:12],
                    "tenant_id": c.tenant_id, "asset_id": asset_id, "campaign_id": c.campaign_id,
                    "stage": stage, "actor_email": actor, "event_ts": None,
                    "metadata": {"reviewer_role": role, "revision_count": rc, "tags": tags, "qa_status": qa},
                    "_dt": dt,
                })

    # Route each event to the first batch whose cutoff is after it; 3% arrive one batch late.
    per_batch: dict[str, list[dict]] = {b: [] for b, _ in BATCHES}
    for ev in sorted(events, key=lambda e: e["_dt"]):
        idx = next(i for i, (_, ing) in enumerate(BATCHES) if ev["_dt"] < midnight(ing))
        if idx < 3 and rng.random() < 0.03:
            idx += 1
            out[BATCHES[idx][0]].defects["workflow_events"]["LATE_EVENT"] += 1
        per_batch[BATCHES[idx][0]].append(ev)

    redeliver = []
    plan = {  # batch: (missing_campaign_id, duplicates, malformed, out_of_order_assets, future_ts)
        B1: (10, 25, 8, 20, 0),
        B2: (0, 5, 2, 0, 2),
        B3: (3, 5, 0, 0, 0),
        B4: (0, 0, 0, 0, 0),
    }
    for bid, evs in per_batch.items():
        bo = out[bid]
        n_missing, n_dup, n_bad, n_ooo, n_future = plan[bid]
        for ev in evs:
            if rng.random() < 0.3:
                ev["event_ts"] = ts_offset(ev["_dt"], rng.choice([-8, -5, -4, 1, 5.5]))
                bo.defects["workflow_events"]["TIMESTAMP_OFFSET_FORMAT"] += 1
            else:
                ev["event_ts"] = ts_z(ev["_dt"])
        for i, ev in enumerate(rng.sample(evs, n_missing)):
            if i % 2:
                ev["campaign_id"] = None
            else:
                del ev["campaign_id"]
        bo.defects["workflow_events"]["MISSING_CAMPAIGN_ID"] += n_missing
        for _ in range(n_future):
            src = rng.choice(evs)
            fut = {**src, "metadata": dict(src["metadata"]), "stage": "published",
                   "_dt": at(date(2027, 1, 15), 12)}
            fut["event_id"] = "evt_" + hashlib.sha1(f"future|{src['event_id']}".encode()).hexdigest()[:12]
            fut["event_ts"] = ts_z(fut["_dt"])
            evs.append(fut)
        bo.defects["workflow_events"]["FUTURE_EVENT_TS"] += n_future

        # Arrival order: by time, except some assets whose events arrive reversed.
        evs.sort(key=lambda e: e["_dt"])
        per_asset = Counter(e["asset_id"] for e in evs)
        assets = sorted(a for a, k in per_asset.items() if k > 2) if n_ooo else []
        for a in rng.sample(assets, min(n_ooo, len(assets))):
            pos = [i for i, e in enumerate(evs) if e["asset_id"] == a]
            for p, e in zip(pos, [evs[p] for p in reversed(pos)]):
                evs[p] = e
        bo.defects["workflow_events"]["OUT_OF_ORDER_ARRIVAL_ASSETS"] += min(n_ooo, len(assets))

        lines = [json.dumps({k: v for k, v in e.items() if k != "_dt"}) for e in evs]
        for i in rng.sample(range(len(lines)), n_bad):
            redeliver.append(lines[i])  # the source re-sends these intact in the backfill batch
            lines[i] = lines[i][: len(lines[i]) // 2]
        bo.defects["workflow_events"]["MALFORMED_JSON"] += n_bad
        for i in rng.sample(range(len(lines)), n_dup):
            lines.insert(rng.randint(0, len(lines)), lines[i])
        bo.defects["workflow_events"]["DUPLICATE_EVENT_ID"] += n_dup
        bo.workflow_lines = lines

    out[B4].workflow_lines.extend(redeliver)
    out[B4].defects["workflow_events"]["BACKFILL_REDELIVERY"] += len(redeliver)


# ----------------------------------------------------------------------------- briefs
PRODUCTS = ["the spring collection", "the loyalty app relaunch", "the new subscription tier",
            "the regional store openings", "the clinical awareness program", "the holiday gift guide"]
AUDIENCES = ["mid-market buyers", "lapsed customers", "first-time parents", "IT decision makers",
             "health-conscious commuters", "Gen Z students", "small business owners"]
KPIS = ["cost per acquisition", "click-through rate", "qualified leads", "return on ad spend",
        "email sign-ups", "video completion rate"]
TONES = ["confident and warm", "plainspoken", "playful but precise", "clinical and reassuring"]
SENTENCES = [
    "The goal is to grow {kpi} for {product} among {audience} in {region}.",
    "Creative should feel {tone} and lead with one clear benefit per asset.",
    "{channel_title} carries the launch, with retargeting picking up engaged visitors after day three.",
    "Every deliverable needs brand review before legal sign-off, and legal needs two business days.",
    "We measure success on {kpi}; secondary signals are reach and frequency within the target band.",
    "Messaging must avoid comparative claims unless substantiation is on file with the client.",
    "Localized variants for {region} reuse the master layout and swap copy, offers and legal lines.",
    "Past campaigns for {audience} responded best to short, specific headlines and real product shots.",
    "The media plan front-loads spend in week one, then shifts budget to the best-performing placements.",
    "Assets are due to the client two weeks before launch so review cycles do not compress production.",
    "Accessibility is required: captions on all video, alt text on static assets and readable contrast.",
    "Any change to offer terms reopens legal review, so lock pricing before the first draft.",
]
SECTIONS = ["Objective", "Audience", "Channels", "Key messages", "Deliverables", "Timeline", "Measurement"]


def brief_text(rng: random.Random, c: Campaign, doc_type: str, target_words: int) -> str:
    vals = {"kpi": rng.choice(KPIS), "product": rng.choice(PRODUCTS), "audience": rng.choice(AUDIENCES),
            "region": c.region, "tone": rng.choice(TONES), "channel_title": c.channel.replace("_", " ").capitalize()}
    parts = [f"# {doc_type.replace('_', ' ').title()}: {c.campaign_id} ({c.tenant_id})", ""]
    words = 0
    i = 0
    while words < target_words:
        parts.append(f"## {SECTIONS[i % len(SECTIONS)]}" + ("" if i < len(SECTIONS) else f" (cont. {i // len(SECTIONS)})"))
        para = " ".join(rng.choice(SENTENCES).format(**vals) for _ in range(rng.randint(3, 6)))
        parts += [para, ""]
        words += len(para.split())
        i += 1
    return "\n".join(parts)


def gen_brief_feed(rng, campaigns, out: dict[str, BatchOut]):
    docs = []
    by_tenant_first = {}
    for c in campaigns:
        by_tenant_first.setdefault(c.tenant_id, c)
        if rng.random() < 0.45:
            docs.append((c, "creative_brief"))
            if rng.random() < 0.25:
                docs.append((c, "media_plan"))
    for c in by_tenant_first.values():
        docs.append((c, "brand_guidelines"))

    horizon = midnight(INGEST[B4])
    written = []
    n = 0
    for c, doc_type in docs:
        upd = midnight(c.start - timedelta(days=rng.randint(3, 20))) + timedelta(hours=rng.randint(8, 18))
        if upd >= horizon:
            continue
        n += 1
        meta = {"doc_id": f"brief_{n:04d}", "tenant_id": c.tenant_id, "campaign_id": c.campaign_id,
                "doc_type": doc_type, "region": c.region,
                "sensitivity_level": "public" if rng.random() < 0.2 else "internal",
                "status": "active", "updated_at": ts_z(upd)}
        text = brief_text(rng, c, doc_type, rng.randint(180, 1400))
        bid = next(b for b, ing in BATCHES if upd < midnight(ing))
        out[bid].briefs.append((meta, text))
        written.append((bid, c, meta, text))

    b1_docs = [(c, m, t) for b, c, m, t in written if b == B1]
    # Two batch-1 briefs have a client contact email pasted into the text.
    for c, m, _ in rng.sample(b1_docs, 2):
        idx = next(i for i, (mm, _) in enumerate(out[B1].briefs) if mm is m)
        mm, tt = out[B1].briefs[idx]
        contact = f"{rng.choice(FIRST)}.{rng.choice(LAST)}@{TENANT_DOMAINS[c.tenant_id]}"
        out[B1].briefs[idx] = (mm, tt + f"\nClient contact for approvals: {contact}\n")
    out[B1].defects["campaign_briefs"]["EMBEDDED_EMAIL"] += 2

    # Batch 2: a revised version of an existing brief (same doc_id, newer updated_at).
    (c, m, t), archived = rng.sample(b1_docs, 2)
    out[B2].briefs.append(({**m, "updated_at": ts_z(at(date(2026, 12, 1), 15))},
                           t + "\n## Revision note\nBudget shifted toward retargeting after week-one results.\n"))
    out[B2].defects["campaign_briefs"]["NEW_VERSION"] += 1

    # Batch 3: one brief archived, one new confidential brief.
    c, m, t = archived
    out[B3].briefs.append(({**m, "status": "archived", "updated_at": ts_z(at(date(2026, 12, 2), 11))}, t))
    out[B3].defects["campaign_briefs"]["ARCHIVED_DOC"] += 1
    c = rng.choice([c for c in campaigns if not c.is_draft])
    n += 1
    out[B3].briefs.append(({"doc_id": f"brief_{n:04d}", "tenant_id": c.tenant_id, "campaign_id": c.campaign_id,
                            "doc_type": "media_plan", "region": c.region, "sensitivity_level": "confidential",
                            "status": "active", "updated_at": ts_z(at(date(2026, 12, 2), 16))},
                           brief_text(rng, c, "media_plan", 900)))
    out[B3].defects["campaign_briefs"]["CONFIDENTIAL_DOC"] += 1


# ----------------------------------------------------------------------------- writing
def write_batch(root: Path, bo: BatchOut, seed: int) -> dict:
    part = f"ingest_date={bo.ingest_date.isoformat()}"
    files = []

    def put(rel: str, data: bytes, rows: int, feed: str):
        p = root / bo.batch_id / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        files.append({"feed": feed, "path": rel, "rows": rows, "bytes": len(data), "sha256": sha256_bytes(data)})

    def csv_bytes(rows, cols):
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
        return buf.getvalue().encode()

    if bo.campaigns:
        put(f"campaigns/{part}/campaigns__{bo.batch_id}.csv", csv_bytes(bo.campaigns, CAMPAIGN_COLS),
            len(bo.campaigns), "campaigns")
    cols = PERF_COLS + (["utm_partner"] if bo.batch_id in DRIFT_BATCHES else [])
    put(f"performance/{part}/performance__{bo.batch_id}.csv", csv_bytes(bo.performance, cols),
        len(bo.performance), "performance")
    put(f"workflow_events/{part}/workflow_events__{bo.batch_id}.jsonl",
        ("\n".join(bo.workflow_lines) + "\n").encode(), len(bo.workflow_lines), "workflow_events")

    manifest_lines = []
    for meta, text in bo.briefs:
        data = text.encode()
        name = f"{meta['doc_id']}.md"
        put(f"campaign_briefs/{part}/{name}", data, 1, "campaign_briefs")
        manifest_lines.append(json.dumps({**meta, "file_name": name, "sha256": sha256_bytes(data)}))
    if manifest_lines:
        put(f"campaign_briefs/{part}/manifest.jsonl", ("\n".join(manifest_lines) + "\n").encode(),
            len(manifest_lines), "campaign_briefs_manifest")

    row_counts = Counter()
    for f in files:
        if f["feed"] != "campaign_briefs":
            row_counts[f["feed"]] += f["rows"]
    manifest = {
        "batch_id": bo.batch_id,
        "ingest_date": bo.ingest_date.isoformat(),
        "seed": seed,
        "generator_version": __version__,
        "row_counts": dict(sorted(row_counts.items())),
        "injected_defects": {feed: {k: v for k, v in sorted(c.items()) if v} for feed, c in bo.defects.items() if +c},
        "files": files,
    }
    (root / bo.batch_id / "_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def safe_reset(out_dir: Path) -> None:
    """Only wipe a directory this script created (or an empty one)."""
    if out_dir.exists():
        if any(out_dir.iterdir()) and not (out_dir / "_generation_summary.json").exists():
            sys.exit(f"refusing to delete {out_dir}: not a generator output directory")
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="data/batches", type=Path)
    ap.add_argument("--seed", default=42, type=int)
    args = ap.parse_args(argv)

    rng = random.Random(args.seed)
    out = {b: BatchOut(b) for b, _ in BATCHES}
    campaigns = build_campaigns(rng)
    expectations = {}
    expectations.update(gen_campaign_feed(rng, campaigns, out))
    expectations.update(gen_performance_feed(rng, args.seed, campaigns, out))
    gen_workflow_feed(rng, campaigns, out)
    gen_brief_feed(rng, campaigns, out)

    safe_reset(args.out)
    manifests = [write_batch(args.out, out[b], args.seed) for b, _ in BATCHES]
    total_rows = sum(sum(m["row_counts"].values()) for m in manifests)
    total_bytes = sum(f["bytes"] for m in manifests for f in m["files"])
    summary = {
        "seed": args.seed,
        "generator_version": __version__,
        "tenants": TENANTS,
        "campaigns": len(campaigns),
        "batches": [m["batch_id"] for m in manifests],
        "total_structured_rows": total_rows,
        "total_brief_documents": sum(1 for m in manifests for f in m["files"] if f["feed"] == "campaign_briefs"),
        "total_bytes": total_bytes,
        "expectations": expectations,
    }
    (args.out / "_generation_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    for m in manifests:
        print(f"{m['batch_id']:<26} rows={m['row_counts']}")
        for feed, d in m["injected_defects"].items():
            print(f"{'':<26}   {feed}: {d}")
    print(f"total structured rows={total_rows}  briefs={summary['total_brief_documents']}  "
          f"size={total_bytes / 1e6:.1f} MB  -> {args.out}")
    return summary


if __name__ == "__main__":
    main()
