# converge-marketing-data-platform

Multi-tenant marketing data platform: synthetic agency sources land in **AWS S3**, a resumable,
containerized **Python** loader validates them against data contracts and MERGEs them into
**BigQuery**, and **dbt** builds tested staging → mart models with tenant isolation and
retention policies. Campaign briefs are chunked into ACL-tagged, OpenSearch-ready JSONL for AI retrieval.

```mermaid
flowchart LR
  Gen[Synthetic Generator<br/>CSV / Nested JSONL / Briefs] --> S3[AWS S3 Raw Zone<br/>Hive-Partitioned]
  S3 --> Ingest[Python / Docker ETL<br/>Contract Check, Hash PII, Checkpoint]
  Ingest --> Q[BigQuery Quarantine<br/>+ Error Codes]
  Ingest --> Raw[BigQuery Raw & Ops Audit<br/>Lineage + Record Hash]
  Raw --> DBT[dbt Models & Tests<br/>Staging → Marts + Reconciliation]
  DBT --> Gov[Tenant Views / RLAP<br/>+ Retention Policy]
  S3 --> AI[Retrieval Chunk Prep<br/>JSONL + ACL Metadata → OpenSearch-Ready]
```

> Status: Week 1 (contracts, generator, S3 landing zone). Results and metrics are added only once measured from real runs.

## Quickstart (local, no cloud needed)

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m src.generate_data                     # deterministic: seed 42 -> data/batches
python -m src.upload_to_s3 --all --dry-run      # shows the S3 keys it would write
python -m src.contracts_validator --all         # accepted / quarantined / drift per feed and batch
pytest                                          # validator, PII hashing, idempotent MERGE rule
```

## Validation, PII and lineage (Week 2, local part)

- [`src/contracts_validator.py`](src/contracts_validator.py) applies the contracts: drops byte-identical
  re-deliveries, type-checks and normalizes rows (status casing, timestamp offsets → UTC), quarantines
  failures with an error code and the raw payload, keeps the newest version per primary key, logs additive
  columns as drift, and rejects a file on a missing required column or more than 5% quarantined.
- [`src/privacy.py`](src/privacy.py) replaces emails with keyed SHA-256 (HMAC) hashes and redacts emails in brief text.
  It refuses to run without `PII_HASH_SALT`.
- [`src/lineage.py`](src/lineage.py) stamps the six lineage columns and holds the MERGE rule: update only when
  `incoming.updated_at >= existing.updated_at` and the `record_hash` changed. Tests replay all four batches
  twice and check that the second pass inserts and updates nothing.

## Source batches

`src/generate_data.py` writes four batch drops for three mock clients (`client_alpha`, `client_beta`,
`client_gamma`). Each batch has a `_manifest.json` with row counts, file sha256s and the exact count of
every defect injected, so validation and dbt tests can be checked against known numbers.

| Batch | What it exercises |
|---|---|
| `batch_001_initial` | Full history. Duplicate record_ids, negative spend, clicks > impressions, status casing drift, null budget, malformed JSON lines, mixed `Z` / offset timestamps, missing campaign_id, out-of-order arrival, emails pasted into briefs |
| `batch_002_incremental` | One new day. Budget updates, byte-identical re-sends, stale replays (older `updated_at`), in-batch version conflicts, future-dated events, a new brief version |
| `batch_003_late_and_drift` | Late-arriving rows for November, 200 restatements, stale replays, new optional column `utm_partner`, one archived and one confidential brief |
| `batch_004_backfill_fix` | Corrected versions of every quarantined row, redelivery of the malformed events, the null-budget fix |

Contracts for each feed live in [`contracts/`](contracts/): columns, types, enums, row rules with error
codes, duplicate-key policy, schema-evolution policy, PII columns and freshness SLAs.

## AWS setup (Week 1)

Do these yourself in your own account; nothing here creates cloud resources automatically.

1. **Budget first.** AWS Billing → Budgets → a monthly cost budget of a few dollars with an email alert. Do the same in GCP Billing → Budgets & alerts before Week 2.
2. **Bucket** (private by default; S3 Block Public Access stays on):
   ```bash
   aws s3api create-bucket --bucket "$S3_BUCKET" --region us-west-2 \
     --create-bucket-configuration LocationConstraint=us-west-2
   aws s3api put-bucket-versioning --bucket "$S3_BUCKET" --versioning-configuration Status=Enabled
   ```
3. **Least-privilege IAM user** for the loader: attach [`infra/aws/s3_ingest_policy.json`](infra/aws/s3_ingest_policy.json)
   (replace `REPLACE_WITH_BUCKET`), store its keys under a named profile, and put that profile name in `.env`.
4. **Upload:** `python -m src.upload_to_s3 --all`. Re-running is a no-op: objects whose sha256 already matches are skipped.

## Security

Credentials never enter the repo: `.env` is gitignored (copy `.env.example`), CI uses GitHub Secrets,
and service-account key files are gitignored by pattern.
