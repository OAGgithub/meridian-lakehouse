-- Bronze: core banking daily export, exactly as received.
-- Every source column STRING (DECISIONS.md #6). Typing, trimming and dedup are silver's job.
-- Re-runnable: CREATE ... IF NOT EXISTS.

CREATE TABLE IF NOT EXISTS meridian.bronze.core_banking_transactions (
  txn_id            STRING    COMMENT 'As received. Natural key; may repeat within a file (double export).',
  account_id        STRING    COMMENT 'As received. Links to account master.',
  counterparty_id   STRING    COMMENT 'As received. The other side; needed for pass-through detection.',
  counterparty_name STRING    COMMENT 'As received, may be blank or padded. Used for sanctions screening.',
  amount            STRING    COMMENT 'STRING on purpose; cast to DECIMAL in silver. Always positive; direction carries sign.',
  currency          STRING    COMMENT 'As received. ISO 4217 code expected.',
  `timestamp`       STRING    COMMENT 'STRING on purpose; mixed formats in source, parsed to UTC in silver.',
  channel           STRING    COMMENT 'As received. wire / ach / card / atm / branch expected.',
  direction         STRING    COMMENT 'As received. debit / credit expected.',
  merchant_category STRING    COMMENT 'As received. MCC-style code; NULL where not applicable.',
  country           STRING    COMMENT 'As received. Country code of the transaction.',
  branch_id         STRING    COMMENT 'As received. NULL where no branch involved.',
  device_id         STRING    COMMENT 'As received. NULL where no device involved.',
  ip_address        STRING    COMMENT 'As received. NULL where no IP involved.',
  _run_id           STRING    COMMENT 'FK to meridian.ops.load_run.run_id.',
  _source_file      STRING    COMMENT 'Volume path of the landed file this row came from.',
  _source_file_hash STRING    COMMENT 'sha256 of the landed file. Idempotency key, with the run status. See DECISIONS.md #10.',
  _ingested_at      TIMESTAMP COMMENT 'UTC time the row was written to bronze.',
  _corrupt_record   STRING    COMMENT 'Raw line if the CSV reader flagged it malformed, else NULL. See DECISIONS.md #11.'
)
COMMENT 'Raw core banking transaction export. Append only, never modified. One file per business date.'
-- delta.appendOnly: Delta rejects UPDATE and DELETE on this table, so "append only" is
-- enforced by the table itself, not just promised by the code.
TBLPROPERTIES ('delta.appendOnly' = 'true');
