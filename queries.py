"""The two report queries, in three forms: raw table on StarRocks, incremental MV on StarRocks,
raw table with FINAL on ClickHouse. Every form returns the same result set."""
import random, re
from sr import DB as SR_DB
from chhttp import DB as CH_DB

START, END = "2024-11-01", "2026-11-01"
SIGN = "CASE WHEN account_type_id IN (5,6,7,8,9,10,13) THEN -1 ELSE 1 END"


def params(n, seed=20261023):
    """n tenant lists; each picks 64, 96 or 128 of the 200 tenants."""
    r = random.Random(seed)
    return [",".join(map(str, r.sample(range(1000001, 1000201), r.choice([64, 96, 128])))) for _ in range(n)]


# QS: monthly payment totals per account type for a set of tenants (single table).
def qs_raw(t, db=SR_DB):
    return f"""SELECT tenant_id, account_type_id, date_trunc('month', txn_date) AS m,
 SUM(amount * {SIGN}) / 10000000 AS net_amount,
 SUM(CASE WHEN txn_type_id = 1 THEN amount ELSE 0 END) / 10000000 AS invoice_amount,
 SUM(CASE WHEN txn_type_id = 2 THEN amount ELSE 0 END) / 10000000 AS bill_amount,
 SUM(CASE WHEN txn_type_id = 3 THEN amount ELSE 0 END) / 10000000 AS payment_amount, COUNT(*) AS line_cnt
 FROM {db}.ledger_line WHERE tenant_id IN ({t}) AND txn_date >= '{START}' AND txn_date < '{END}'
 AND account_type_id IN (10,13,14,11,12) AND is_memo = 0 AND txn_type_id = 3
 GROUP BY tenant_id, account_type_id, date_trunc('month', txn_date) ORDER BY tenant_id, account_type_id, m"""


def qs_imv(t):
    return f"""SELECT tenant_id, account_type_id, m,
 SUM(amount * {SIGN}) / 10000000 AS net_amount,
 SUM(CASE WHEN txn_type_id = 1 THEN amount ELSE 0 END) / 10000000 AS invoice_amount,
 SUM(CASE WHEN txn_type_id = 2 THEN amount ELSE 0 END) / 10000000 AS bill_amount,
 SUM(CASE WHEN txn_type_id = 3 THEN amount ELSE 0 END) / 10000000 AS payment_amount, SUM(line_cnt) AS line_cnt
 FROM {SR_DB}.imv_s WHERE tenant_id IN ({t}) AND m >= '{START}' AND m < '{END}' AND txn_type_id = 3
 GROUP BY tenant_id, account_type_id, m ORDER BY tenant_id, account_type_id, m"""


# QM: monthly P&L by account and offset account for one account group (two joins to the account table).
def qm_raw(t, db=SR_DB):
    return f"""SELECT a.level1_name, a.level2_name, a.full_name AS account_full_name, o.full_name AS offset_account_full_name,
 date_trunc('month', f.txn_date) AS m,
 SUM(f.amount * CASE WHEN f.account_type_id IN (5,6,7,8,9,10,13) THEN -1 ELSE 1 END) / 10000000 AS net_amount,
 SUM(CASE WHEN f.txn_type_id = 1 THEN f.amount ELSE 0 END) / 10000000 AS invoice_amount,
 SUM(CASE WHEN f.txn_type_id = 2 THEN f.amount ELSE 0 END) / 10000000 AS bill_amount, COUNT(*) AS line_cnt
 FROM {db}.ledger_line f
 JOIN {db}.account a ON f.tenant_id = a.tenant_id AND f.account_id = a.account_id
 JOIN {db}.account o ON f.tenant_id = o.tenant_id AND f.offset_account_id = o.account_id
 WHERE f.tenant_id IN ({t}) AND f.txn_date >= '{START}' AND f.txn_date < '{END}'
 AND a.account_type_id IN (10,13,14,11,12) AND a.status = 1 AND f.is_memo = 0
 AND a.level2_name = 'Operating Expense:Group2'
 GROUP BY a.level1_name, a.level2_name, a.full_name, o.full_name, date_trunc('month', f.txn_date)
 ORDER BY account_full_name, offset_account_full_name, m"""


def qm_imv(t):
    return f"""SELECT level1_name, level2_name, account_full_name, offset_account_full_name, m,
 SUM(net_amount) / 10000000 AS net_amount, SUM(invoice_amount) / 10000000 AS invoice_amount,
 SUM(bill_amount) / 10000000 AS bill_amount, SUM(line_cnt) AS line_cnt
 FROM {SR_DB}.imv_m WHERE tenant_id IN ({t}) AND m >= '{START}' AND m < '{END}'
 AND level2_name = 'Operating Expense:Group2'
 GROUP BY level1_name, level2_name, account_full_name, offset_account_full_name, m
 ORDER BY account_full_name, offset_account_full_name, m"""


def to_clickhouse(sql):
    """Same query for ClickHouse: FINAL on the fact table (deduplicates at read time), toStartOfMonth."""
    sql = sql.replace(f"{SR_DB}.", f"{CH_DB}.")
    sql = re.sub(r"date_trunc\('month', ([\w.]+)\)", r"toStartOfMonth(\1)", sql)
    sql = sql.replace(f"FROM {CH_DB}.ledger_line f\n", f"FROM {CH_DB}.ledger_line AS f FINAL\n")
    sql = sql.replace(f"FROM {CH_DB}.ledger_line WHERE", f"FROM {CH_DB}.ledger_line FINAL WHERE")
    return sql


def qs_ch(t): return to_clickhouse(qs_raw(t))
def qm_ch(t): return to_clickhouse(qm_raw(t))


CH_SETTINGS = {"use_query_cache": 0, "do_not_merge_across_partitions_select_final": 1}


def normalize(rows):
    """Compare result sets across engines: dates as YYYY-MM-DD, numbers rounded to 0.1."""
    out = []
    for r in rows:
        row = []
        for v in r:
            s = str(v)
            if re.match(r"^\d{4}-\d{2}-\d{2}", s): row.append(s[:10]); continue
            try: row.append(f"{round(float(s), 1):.1f}")
            except ValueError: row.append(s)
        out.append(tuple(row))
    return out
