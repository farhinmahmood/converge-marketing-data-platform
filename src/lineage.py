"""The six lineage columns stamped on every ingested row, and the merge rule they support."""
from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import date, datetime, timezone

from src import __version__

LINEAGE_COLUMNS = ["source_system", "source_record_id", "batch_id", "ingested_at",
                   "pipeline_version", "record_hash"]


def pipeline_version() -> str:
    """semver plus git short SHA when available, e.g. 0.1.0+7af159f."""
    try:
        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True,
                             text=True, check=True, timeout=5).stdout.strip()
        return f"{__version__}+{sha}"
    except (OSError, subprocess.SubprocessError):
        return __version__


def _jsonable(v):
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return v


def record_hash(row: dict, exclude: set[str] | None = None) -> str:
    """SHA-256 of the business payload: lineage, private (_) and excluded keys are ignored,
    keys are sorted, so the hash changes only when business values change."""
    skip = set(LINEAGE_COLUMNS) | (exclude or set())
    # None and absent hash the same, so a newly added optional column does not look like a change.
    payload = {k: _jsonable(v) for k, v in sorted(row.items())
               if k not in skip and not k.startswith("_") and v is not None}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str, separators=(",", ":")).encode()).hexdigest()


def add_lineage(row: dict, *, source_system: str, source_record_id: str, batch_id: str,
                ingested_at: datetime, version: str, hash_exclude: set[str] | None = None) -> dict:
    out = {k: v for k, v in row.items() if not k.startswith("_")}
    out.update({
        "source_system": source_system,
        "source_record_id": source_record_id,
        "batch_id": batch_id,
        "ingested_at": ingested_at.astimezone(timezone.utc),
        "pipeline_version": version,
        "record_hash": record_hash(row, hash_exclude),
    })
    return out


def should_update(existing: dict | None, incoming: dict, watermark: str = "updated_at") -> bool:
    """The MERGE rule: insert new keys; update only when the incoming row is not older AND
    its business payload actually changed. Replays and stale files become no-ops."""
    if existing is None:
        return True
    return incoming[watermark] >= existing[watermark] and incoming["record_hash"] != existing["record_hash"]


def merge(target: dict[tuple, dict], incoming: list[dict], key: tuple[str, ...],
          watermark: str = "updated_at") -> dict[str, int]:
    """In-memory reference implementation of the BigQuery MERGE, used by tests and dry runs."""
    stats = {"inserted": 0, "updated": 0, "unchanged_or_stale": 0}
    for row in incoming:
        k = tuple(row[c] for c in key)
        cur = target.get(k)
        if cur is None:
            target[k] = row
            stats["inserted"] += 1
        elif should_update(cur, row, watermark):
            target[k] = row
            stats["updated"] += 1
        else:
            stats["unchanged_or_stale"] += 1
    return stats
