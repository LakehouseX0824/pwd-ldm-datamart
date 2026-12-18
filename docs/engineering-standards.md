# Engineering standards

## Data safety
- Bronze preserves source events; do not overwrite source history.
- Never commit credentials, tokens, production extracts or unmasked personal data.
- Unit tests use synthetic fixtures only.
- Gold publication is blocked until reconciliation and business-owner sign-off.

## Processing guarantees
- Event IDs are deterministic SHA-256 fingerprints across source, key, operation,
  source sequence/update timestamp and serialized payload.
- Delta MERGE inserts unseen event IDs, making retries idempotent for identical events.
- Structured Streaming requires a durable checkpoint outside ephemeral cluster storage.
- Advance source watermarks only after target write and audit commit succeed.
- Preserve deletes as CDC tombstone events in Bronze.

## Quality gates
- Fail fast for missing required columns and malformed contract metadata.
- Quarantine invalid rows with rule, source, run ID and original payload.
- Track input, accepted, rejected, duplicate and written counts.
- Use source LSN/sequence for CDC ordering where available.
- Block promotion when critical rules fail or reconciliation exceeds approved tolerance.

## Performance
- Prefer native Spark SQL expressions over Python UDFs.
- Avoid collect()/toPandas() on unbounded datasets.
- Project columns only after preserving the raw source payload.
- Partition only when measured volume and access patterns justify it.
- Apply compaction/clustering only after workload measurement and platform support checks.

## Business-rule governance
Learning-credit rules, completion criteria, mandatory-training policy, equivalencies,
due-date grace periods, employee eligibility and KPI formulas require versioned approval.
Each rule must have an owner, effective date, positive/negative examples and reconciliation tests.
