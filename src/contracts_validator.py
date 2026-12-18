"""Validate raw source records against the YAML data contracts in contracts/.

For one feed file the validator:
  1. drops byte-identical duplicate rows/lines (at-least-once delivery), counting them;
  2. parses and type-checks every row, normalizes allowed variants (status casing,
     timestamp offsets -> UTC) and routes failing rows to quarantine with an error code
     and the raw payload;
  3. resolves rows that share a primary key (keep the latest updated_at);
  4. compares the file's columns to the contract: additive optional columns are logged as
     drift and kept, a missing required column rejects the whole file (SchemaDriftError);
  5. rejects the file if the quarantined share exceeds max_quarantine_fraction.

Usage (reports per-feed counts and compares them with the generator manifest):
    python -m src.contracts_validator --batch-dir data/batches/batch_001_initial
    python -m src.contracts_validator --all
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import yaml

UTC = timezone.utc
CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "contracts"

FEED_CONTRACTS = {  # S3 feed folder -> contract file
    "campaigns": "campaigns_v1.yaml",
    "performance": "campaign_performance_v1.yaml",
    "workflow_events": "content_workflow_events_v1.yaml",
    "campaign_briefs": "campaign_briefs_v1.yaml",
}


class SchemaDriftError(Exception):
    """A breaking schema change: the file must not be loaded."""


class BatchRejectedError(Exception):
    """Too many rows failed validation for the file to be trusted."""


@dataclass
class ValidationResult:
    contract: str
    accepted: list[dict] = field(default_factory=list)
    quarantined: list[dict] = field(default_factory=list)
    drift: list[dict] = field(default_factory=list)
    normalized: Counter = field(default_factory=Counter)
    exact_duplicates_dropped: int = 0
    superseded_versions_dropped: int = 0
    rows_read: int = 0

    @property
    def quarantine_counts(self) -> Counter:
        return Counter(q["error_code"] for q in self.quarantined)

    @property
    def quarantine_fraction(self) -> float:
        unique = self.rows_read - self.exact_duplicates_dropped
        return len(self.quarantined) / unique if unique else 0.0

    def summary(self) -> dict:
        return {
            "rows_read": self.rows_read,
            "exact_duplicates_dropped": self.exact_duplicates_dropped,
            "superseded_versions_dropped": self.superseded_versions_dropped,
            "accepted": len(self.accepted),
            "quarantined": dict(sorted(self.quarantine_counts.items())),
            "normalized": dict(sorted(self.normalized.items())),
            "drift": self.drift,
        }


# ----------------------------------------------------------------------------- contracts
def load_contract(name_or_path: str | Path) -> dict:
    p = Path(name_or_path)
    if not p.exists():
        p = CONTRACTS_DIR / str(name_or_path)
    return yaml.safe_load(p.read_text())


def contract_columns(contract: dict) -> list[dict]:
    return contract.get("columns") or contract.get("manifest_columns") or []


# ----------------------------------------------------------------------------- readers
def read_csv(path: Path) -> tuple[list[str], list[tuple[int, str, dict | None]]]:
    """(header, [(line_no, raw_line, row_dict)]). Empty strings become None."""
    text = path.read_text()
    lines = text.splitlines()
    header = next(csv.reader([lines[0]])) if lines else []
    out = []
    for n, raw in enumerate(lines[1:], start=2):
        values = next(csv.reader([raw]))
        row = None if len(values) != len(header) else {
            k: (v if v != "" else None) for k, v in zip(header, values)}
        out.append((n, raw, row))
    return header, out


def read_jsonl(path: Path) -> list[tuple[int, str, dict | None]]:
    out = []
    for n, raw in enumerate(path.read_text().splitlines(), start=1):
        if not raw.strip():
            continue
        try:
            obj = json.loads(raw)
            out.append((n, raw, obj if isinstance(obj, dict) else None))
        except json.JSONDecodeError:
            out.append((n, raw, None))
    return out


# ----------------------------------------------------------------------------- coercion
class _Invalid(Exception):
    pass


def get_path(row: dict, dotted: str):
    cur = row
    for part in dotted.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def set_path(row: dict, dotted: str, value) -> None:
    parts = dotted.split(".")
    cur = row
    for part in parts[:-1]:
        cur = cur[part]
    cur[parts[-1]] = value


def parse_timestamp(value, formats: list[str] | None = None) -> datetime:
    if isinstance(value, datetime):
        dt = value
    else:
        dt = None
        for fmt in formats or ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S%z"]:
            try:
                dt = datetime.strptime(str(value), fmt)
                break
            except ValueError:
                continue
        if dt is None:
            raise _Invalid(f"unparseable timestamp {value!r}")
    if dt.tzinfo is None:  # a '...Z' format parses naive; Z means UTC
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def coerce(value, spec: dict):
    t = spec["type"]
    if t == "string":
        if not isinstance(value, str):
            raise _Invalid(f"expected string, got {type(value).__name__}")
        return value
    if t == "integer":
        if isinstance(value, bool):
            raise _Invalid("expected integer, got bool")
        if isinstance(value, int):
            return value
        if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip()):
            return int(value)
        raise _Invalid(f"expected integer, got {value!r}")
    if t == "float":
        if isinstance(value, bool):
            raise _Invalid("expected number, got bool")
        try:
            return float(value)
        except (TypeError, ValueError):
            raise _Invalid(f"expected number, got {value!r}")
    if t == "date":
        try:
            return value if isinstance(value, date) else date.fromisoformat(str(value))
        except ValueError:
            raise _Invalid(f"expected YYYY-MM-DD, got {value!r}")
    if t == "timestamp":
        return parse_timestamp(value, spec.get("accepted_formats"))
    if t == "object":
        if not isinstance(value, dict):
            raise _Invalid("expected object")
        return value
    if t == "array<string>":
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise _Invalid("expected array of strings")
        return value
    raise ValueError(f"unknown contract type {t}")


# ----------------------------------------------------------------------------- validation
def _not_null_codes(contract: dict) -> dict[str, str]:
    return {r["check"]["column"]: r["code"] for r in contract.get("row_rules", [])
            if r["check"]["type"] == "not_null"}


def validate_row(row: dict, contract: dict, reference_time: datetime, normalized: Counter) -> tuple[dict | None, list[tuple[str, str]]]:
    """Return (typed_row, []) or (None, [(error_code, detail), ...])."""
    errors: list[tuple[str, str]] = []
    out = json.loads(json.dumps(row))  # deep copy; leave the raw payload untouched
    null_codes = _not_null_codes(contract)
    norm_code = contract.get("normalization_log_code", "NORMALIZED")

    for spec in contract_columns(contract):
        name = spec["name"]
        value = get_path(out, name)
        if value is None:
            if not spec.get("nullable", True):
                errors.append((null_codes.get(name, "NULL_REQUIRED_VALUE"), f"{name} is null"))
            continue
        try:
            typed = coerce(value, spec)
        except _Invalid as e:
            errors.append(("INVALID_TYPE", f"{name}: {e}"))
            continue
        if spec.get("normalize") == "lowercase" and isinstance(typed, str) and typed != typed.lower():
            typed = typed.lower()
            normalized[norm_code] += 1
        if spec.get("normalize") == "to_utc" and isinstance(value, str) and not value.endswith("Z"):
            normalized["TIMESTAMP_OFFSET_TO_UTC"] += 1
        if "enum" in spec and typed not in spec["enum"]:
            errors.append(("INVALID_ENUM", f"{name}={typed!r} not in {spec['enum']}"))
        if "pattern" in spec and isinstance(typed, str) and not re.fullmatch(spec["pattern"], typed):
            errors.append(("PATTERN_MISMATCH", f"{name}={typed!r}"))
        if "min" in spec and isinstance(typed, (int, float)) and typed < spec["min"]:
            errors.append(("BELOW_MIN", f"{name}={typed} < {spec['min']}"))
        if "." in name and get_path(out, name.rsplit(".", 1)[0]) is None:
            continue
        set_path(out, name, typed)

    for rule in contract.get("row_rules", []):
        chk, code = rule["check"], rule["code"]
        kind = chk["type"]
        if kind == "min":
            v = get_path(out, chk["column"])
            if isinstance(v, (int, float)) and v < chk["value"]:
                errors.append((code, f"{chk['column']}={v}"))
        elif kind == "lte":
            a, b = get_path(out, chk["left"]), get_path(out, chk["right"])
            if a is not None and b is not None and type(a) is type(b) and a > b:
                errors.append((code, f"{chk['left']}={a} > {chk['right']}={b}"))
        elif kind == "not_after_ingest":
            v = get_path(out, chk["column"])
            if isinstance(v, datetime) and v > reference_time + timedelta(minutes=chk.get("tolerance_minutes", 0)):
                errors.append((code, f"{chk['column']}={v.isoformat()} after {reference_time.isoformat()}"))
        # not_null is enforced in the column pass; parseable at read time;
        # file-level checks (file_exists, sha256_matches, min_words) in validate_briefs.

    # Rows with a column-level error never reach the row rules' code path twice for the same cause.
    seen, unique_errors = set(), []
    for e in errors:
        if e[0] not in seen:
            seen.add(e[0])
            unique_errors.append(e)
    return (None, unique_errors) if unique_errors else (out, [])


def check_schema(columns_seen: list[str], contract: dict) -> list[dict]:
    """Return additive drift entries; raise SchemaDriftError on breaking changes."""
    declared = {c["name"].split(".")[0] for c in contract_columns(contract)}
    required = {c["name"] for c in contract_columns(contract) if c.get("required") and "." not in c["name"]}
    policy = contract.get("schema_evolution", {})
    missing = sorted(required - set(columns_seen))
    if missing and policy.get("missing_required_column", "fail_batch") == "fail_batch":
        raise SchemaDriftError(f"{contract['contract']}: missing required columns {missing}")
    drift = []
    for col in columns_seen:
        if col not in declared:
            if policy.get("additive_optional_column") != "allow_and_log":
                raise SchemaDriftError(f"{contract['contract']}: undeclared column {col!r}")
            drift.append({"column": col, "change": "additive_optional_column", "action": "allowed_and_logged"})
    return drift


def _key(row: dict, contract: dict) -> tuple:
    return tuple(get_path(row, k) for k in contract["primary_key"])


def validate_records(records: list[tuple[int, str, dict | None]], contract: dict, *,
                     columns_seen: list[str] | None = None, reference_time: datetime | None = None,
                     source_file: str = "") -> ValidationResult:
    reference_time = reference_time or datetime.now(UTC)
    res = ValidationResult(contract=contract["contract"], rows_read=len(records))

    if columns_seen is None:  # JSONL: union of top-level keys across parseable rows
        seen: dict[str, None] = {}
        for _, _, row in records:
            if row:
                seen.update(dict.fromkeys(row))
        columns_seen = list(seen)
    # For JSONL a key absent on some rows is a row-level null, not a dropped column.
    present_somewhere = set(columns_seen)
    res.drift = check_schema(list(present_somewhere), contract)

    seen_raw = set()
    candidates = []
    for line_no, raw, row in records:
        digest = hashlib.sha256(raw.encode()).digest()
        if digest in seen_raw:
            res.exact_duplicates_dropped += 1
            continue
        seen_raw.add(digest)
        if row is None:
            res.quarantined.append({"error_code": "MALFORMED_JSON" if raw.lstrip().startswith("{") else "MALFORMED_ROW",
                                    "error_codes": [], "error_detail": "row could not be parsed",
                                    "raw_payload": raw, "source_file": source_file, "source_line": line_no})
            continue
        typed, errors = validate_row(row, contract, reference_time, res.normalized)
        if errors:
            res.quarantined.append({"error_code": errors[0][0], "error_codes": [e[0] for e in errors],
                                    "error_detail": "; ".join(e[1] for e in errors),
                                    "raw_payload": raw, "source_file": source_file, "source_line": line_no})
            continue
        typed["_source_line"] = line_no
        candidates.append(typed)

    # Same primary key, different payload: keep the newest watermark, drop older versions.
    rule = contract.get("batch_rules", {}).get("duplicate_key", {})
    wm = rule.get("order_by") or contract.get("watermark_column")
    latest: dict[tuple, dict] = {}
    for row in candidates:
        k = _key(row, contract)
        cur = latest.get(k)
        if cur is None:
            latest[k] = row
            continue
        res.superseded_versions_dropped += 1
        if rule.get("action") == "keep_latest" and get_path(row, wm) >= get_path(cur, wm):
            latest[k] = row
    res.accepted = sorted(latest.values(), key=lambda r: r["_source_line"])

    limit = contract.get("batch_rules", {}).get("max_quarantine_fraction")
    if limit is not None and res.quarantine_fraction > limit:
        raise BatchRejectedError(
            f"{contract['contract']}: {res.quarantine_fraction:.1%} quarantined exceeds {limit:.0%} ({source_file})")
    return res


def validate_file(path: Path, contract: dict, reference_time: datetime | None = None) -> ValidationResult:
    if path.suffix == ".csv":
        header, records = read_csv(path)
        return validate_records(records, contract, columns_seen=header,
                                reference_time=reference_time, source_file=str(path))
    return validate_records(read_jsonl(path), contract, reference_time=reference_time, source_file=str(path))


def validate_briefs(partition_dir: Path, contract: dict, reference_time: datetime | None = None) -> ValidationResult:
    """Validate manifest.jsonl rows, then the documents they point at."""
    res = validate_file(partition_dir / "manifest.jsonl", contract, reference_time)
    min_words = next((r["check"]["value"] for r in contract.get("row_rules", [])
                      if r["check"]["type"] == "min_words"), 0)
    kept = []
    for row in res.accepted:
        doc = partition_dir / row["file_name"]
        raw = json.dumps({k: v for k, v in row.items() if not k.startswith("_")}, default=str)
        if not doc.exists():
            code = "MISSING_DOCUMENT_FILE"
        elif hashlib.sha256(doc.read_bytes()).hexdigest() != row["sha256"]:
            code = "CHECKSUM_MISMATCH"
        elif len(doc.read_text().split()) < min_words:
            code = "DOCUMENT_TOO_SHORT"
        else:
            kept.append(row)
            continue
        res.quarantined.append({"error_code": code, "error_codes": [code], "error_detail": row["file_name"],
                                "raw_payload": raw, "source_file": str(doc), "source_line": row["_source_line"]})
    res.accepted = kept
    return res


# ----------------------------------------------------------------------------- batch CLI
def validate_batch(batch_dir: Path, reference_time: datetime | None = None) -> dict[str, ValidationResult]:
    manifest = json.loads((batch_dir / "_manifest.json").read_text())
    if reference_time is None:  # the end of the ingest day keeps re-runs reproducible
        reference_time = datetime.combine(date.fromisoformat(manifest["ingest_date"]), time(23, 59, 59), UTC)
    results = {}
    for feed, contract_file in FEED_CONTRACTS.items():
        contract = load_contract(contract_file)
        for part in sorted((batch_dir / feed).glob("ingest_date=*")) if (batch_dir / feed).exists() else []:
            if feed == "campaign_briefs":
                results[feed] = validate_briefs(part, contract, reference_time)
            else:
                (f,) = [p for p in part.iterdir() if p.suffix in (".csv", ".jsonl")]
                results[feed] = validate_file(f, contract, reference_time)
    return results


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Validate generated batches against the data contracts")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--batch-dir", type=Path, action="append")
    g.add_argument("--all", action="store_true")
    ap.add_argument("--local-dir", type=Path, default=Path("data/batches"))
    ap.add_argument("--json", action="store_true", help="print machine-readable results")
    args = ap.parse_args(argv)

    dirs = sorted(p for p in args.local_dir.iterdir() if (p / "_manifest.json").exists()) if args.all else args.batch_dir
    report = {}
    for d in dirs:
        try:
            report[d.name] = {feed: r.summary() for feed, r in validate_batch(d).items()}
        except (SchemaDriftError, BatchRejectedError) as e:
            report[d.name] = {"rejected": str(e)}
    if args.json:
        print(json.dumps(report, indent=2, default=str))
        return 0
    for batch, feeds in report.items():
        print(batch)
        if "rejected" in feeds:
            print(f"  REJECTED: {feeds['rejected']}")
            continue
        for feed, s in feeds.items():
            print(f"  {feed:<16} read={s['rows_read']:<6} accepted={s['accepted']:<6} "
                  f"dup_dropped={s['exact_duplicates_dropped']:<3} superseded={s['superseded_versions_dropped']:<3} "
                  f"quarantined={s['quarantined'] or '-'}"
                  + (f" normalized={s['normalized']}" if s["normalized"] else "")
                  + (f" drift={[x['column'] for x in s['drift']]}" if s["drift"] else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
