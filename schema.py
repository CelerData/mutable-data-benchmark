"""Table definitions and data generation for both engines. All data is synthetic and deterministic."""
from sr import DB as SR_DB
from chhttp import DB as CH_DB

TENANTS = 200
ACCOUNTS = 300          # accounts per tenant
CANARY = 1000999        # tenant used only by the freshness probe

LINE_COLS = ["tenant_id", "txn_id", "line_seq", "txn_date", "txn_type_id", "account_id", "account_type_id",
             "offset_account_id", "counterparty_id", "counterparty_name", "customer_id", "amount", "base_amount",
             "currency", "is_memo", "description", "attrs", "version"]

SR_DDL = [f"""CREATE TABLE IF NOT EXISTS {SR_DB}.ledger_line (
  tenant_id BIGINT NOT NULL, txn_id BIGINT NOT NULL, line_seq INT NOT NULL, txn_date DATE NOT NULL,
  txn_type_id SMALLINT, account_id INT, account_type_id SMALLINT, offset_account_id INT,
  counterparty_id INT, counterparty_name VARCHAR(256), customer_id INT,
  amount BIGINT, base_amount BIGINT, currency VARCHAR(4), is_memo TINYINT,
  description VARCHAR(2000), attrs JSON, version BIGINT
) PRIMARY KEY (tenant_id, txn_id, line_seq, txn_date)
PARTITION BY date_trunc('month', txn_date)
DISTRIBUTED BY HASH(tenant_id) BUCKETS 3
PROPERTIES ("enable_change_data_capture" = "true", "enable_persistent_index" = "true", "persistent_index_type" = "CLOUD_NATIVE")""",
f"""CREATE TABLE IF NOT EXISTS {SR_DB}.account (
  tenant_id BIGINT NOT NULL, account_id INT NOT NULL, account_type_id SMALLINT, name VARCHAR(256),
  full_name VARCHAR(1024), parent_account_id INT, level1_name VARCHAR(256), level2_name VARCHAR(256),
  status TINYINT, version BIGINT
) PRIMARY KEY (tenant_id, account_id)
DISTRIBUTED BY HASH(tenant_id) BUCKETS 3
PROPERTIES ("enable_change_data_capture" = "true")"""]

# Incremental materialized views. They are refreshed in a loop during the test.
SR_IMV = [f"""CREATE MATERIALIZED VIEW IF NOT EXISTS {SR_DB}.imv_s
REFRESH DEFERRED MANUAL PROPERTIES ('refresh_mode' = 'INCREMENTAL') AS
SELECT tenant_id, account_type_id, txn_type_id, date_trunc('month', txn_date) AS m,
       SUM(amount) AS amount, COUNT(*) AS line_cnt
FROM {SR_DB}.ledger_line
WHERE account_type_id IN (10, 13, 14, 11, 12) AND is_memo = 0
GROUP BY tenant_id, account_type_id, txn_type_id, date_trunc('month', txn_date)""",
f"""CREATE MATERIALIZED VIEW IF NOT EXISTS {SR_DB}.imv_m
REFRESH DEFERRED MANUAL PROPERTIES ('refresh_mode' = 'INCREMENTAL') AS
SELECT f.tenant_id, a.level1_name, a.level2_name, a.full_name AS account_full_name,
       o.full_name AS offset_account_full_name, date_trunc('month', f.txn_date) AS m,
       SUM(f.amount * CASE WHEN f.account_type_id IN (5,6,7,8,9,10,13) THEN -1 ELSE 1 END) AS net_amount,
       SUM(IF(f.txn_type_id = 1, f.amount, 0)) AS invoice_amount,
       SUM(IF(f.txn_type_id = 2, f.amount, 0)) AS bill_amount,
       COUNT(*) AS line_cnt
FROM {SR_DB}.ledger_line f
JOIN {SR_DB}.account a ON f.tenant_id = a.tenant_id AND f.account_id = a.account_id
JOIN {SR_DB}.account o ON f.tenant_id = o.tenant_id AND f.offset_account_id = o.account_id
WHERE a.account_type_id IN (10, 13, 14, 11, 12) AND a.status = 1 AND f.is_memo = 0
GROUP BY f.tenant_id, a.level1_name, a.level2_name, a.full_name, o.full_name, date_trunc('month', f.txn_date)"""]

CH_DDL = [f"CREATE DATABASE IF NOT EXISTS {CH_DB}",
f"""CREATE TABLE IF NOT EXISTS {CH_DB}.ledger_line (
  tenant_id Int64, txn_id Int64, line_seq Int32, txn_date Date, txn_type_id Int16, account_id Int32,
  account_type_id Int16, offset_account_id Int32, counterparty_id Int32, counterparty_name String,
  customer_id Int32, amount Int64, base_amount Int64, currency String, is_memo Int8,
  description String, attrs String, version Int64
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(txn_date)
ORDER BY (tenant_id, txn_id, line_seq, txn_date)""",
f"""CREATE TABLE IF NOT EXISTS {CH_DB}.account (
  tenant_id Int64, account_id Int32, account_type_id Int16, name String, full_name String,
  parent_account_id Int32, level1_name String, level2_name String, status Int8, version Int64
) ENGINE = ReplacingMergeTree(version)
ORDER BY (tenant_id, account_id)"""]

_TYPE = "CASE {a} % 10 WHEN 0 THEN 10 WHEN 1 THEN 13 WHEN 2 THEN 14 WHEN 3 THEN 11 WHEN 4 THEN 12 WHEN 5 THEN 5 WHEN 6 THEN 6 WHEN 7 THEN 7 WHEN 8 THEN 8 ELSE 9 END"
_L1 = ("CASE {t} WHEN 5 THEN 'Revenue' WHEN 10 THEN 'Revenue' WHEN 6 THEN 'Cost of Goods' WHEN 13 THEN 'Cost of Goods' "
       "WHEN 7 THEN 'Operating Expense' WHEN 14 THEN 'Operating Expense' WHEN 8 THEN 'Other Income' WHEN 11 THEN 'Other Income' "
       "ELSE 'Other Expense' END")

# 200 tenants x 300 accounts. Account a has type from a % 10, group a % 12; accounts 1..12 are top level.
SR_GEN_ACCOUNTS = f"""INSERT INTO {SR_DB}.account
SELECT t, a, typ, concat('Acct', a), concat(l1, ':Group', a % 12, ':Acct', a), IF(a <= 12, 0, a % 12 + 1),
       l1, concat(l1, ':Group', a % 12), 1, 0
FROM (SELECT t, a, typ, {_L1.format(t='typ')} AS l1
      FROM (SELECT 1000001 + n DIV {ACCOUNTS} AS t, n % {ACCOUNTS} + 1 AS a, {_TYPE.format(a='(n % 300 + 1)')} AS typ
            FROM TABLE(generate_series(0, {TENANTS * ACCOUNTS - 1})) g(n)) x) y"""

# Canary tenant: 300 revenue accounts, used only by the freshness probe.
SR_GEN_CANARY_ACCOUNTS = f"""INSERT INTO {SR_DB}.account
SELECT {CANARY}, n, 10, concat('Acct', n), concat('Revenue:Group0:Acct', n), 0, 'Revenue', 'Revenue:Group0', 1, 0
FROM TABLE(generate_series(1, {ACCOUNTS})) g(n)"""

# Ledger lines. Tenant id = 1 + floor(200 * u^3): largest tenant holds (1/200)^(1/3) ~ 17% of rows.
# 24 months of dates (2024-11-01 .. 2026-10-31), 5 transaction types, 300 accounts.
SR_GEN_LINES = f"""INSERT INTO {SR_DB}.ledger_line
SELECT 1000000 + CAST(floor({TENANTS} * pow((abs(h1) % 1000000) / 1000000.0, 3)) AS INT) + 1, n, 1,
  date_add('2024-11-01', abs(h2) % 730), abs(h3) % 5 + 1, acct, {_TYPE.format(a='acct')}, (acct * 7) % 300 + 1,
  abs(h4 DIV 300) % 2000 + 1, concat('Counterparty-', abs(h4 DIV 300) % 2000 + 1), abs(h2 DIV 730) % 500,
  CAST(abs(h2) AS BIGINT) * 10, CAST(abs(h2) AS BIGINT) * 10, 'USD', IF(abs(h1) % 20 = 0, 1, 0),
  concat('desc-', n % 9973), parse_json('{{{{}}}}'), 0
FROM (SELECT generate_series AS n, murmur_hash3_32(generate_series) AS h1,
        murmur_hash3_32(generate_series * 7 + 1) AS h2, murmur_hash3_32(generate_series * 13 + 5) AS h3,
        murmur_hash3_32(generate_series * 31 + 3) AS h4,
        abs(murmur_hash3_32(generate_series * 17 + 11)) % 300 + 1 AS acct
      FROM TABLE(generate_series({{lo}}, {{hi}}))) s"""
