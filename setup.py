"""Build the dataset on both engines.

usage:
  python3 setup.py sr_gen     # StarRocks: tables, 60,000 accounts, ROWS ledger lines (default 100M)
  python3 setup.py sr_imv     # StarRocks: create the two incremental MVs, refresh them once, collect statistics
  python3 setup.py ch_load    # ClickHouse: tables, copy both tables from StarRocks with mysql(), OPTIMIZE ... FINAL
  python3 setup.py check      # row count and amount checksum on both engines
"""
import os, sys, time
import schema as S
from sr import conn, q, DB as SR_DB
from chhttp import CH, DB as CH_DB

ROWS = int(os.environ.get("ROWS", 100_000_000))
SEGMENT = int(os.environ.get("SEGMENT", 10_000_000))


def sr_gen():
    c = conn(db=False); c.cursor().execute(f"CREATE DATABASE IF NOT EXISTS {SR_DB}"); c.close()
    c = conn(); cur = c.cursor()
    for s in ("SET query_timeout=7200", "SET insert_timeout=7200"): cur.execute(s)
    for ddl in S.SR_DDL: cur.execute(ddl)
    q(S.SR_GEN_ACCOUNTS, c); q(S.SR_GEN_CANARY_ACCOUNTS, c)
    print("accounts", q(f"SELECT count(*) FROM {SR_DB}.account", c)[0][0][0], flush=True)
    for lo in range(1, ROWS + 1, SEGMENT):
        hi = min(lo + SEGMENT - 1, ROWS)
        _, s = q(S.SR_GEN_LINES.format(lo=lo, hi=hi), c)
        print(f"lines {lo}-{hi} {s:.0f}s", flush=True)


def sr_imv():
    c = conn(); cur = c.cursor(); cur.execute("SET query_timeout=7200")
    for ddl in S.SR_IMV: cur.execute(ddl)
    for mv in ("imv_s", "imv_m"):
        _, s = q(f"REFRESH MATERIALIZED VIEW {SR_DB}.{mv} WITH SYNC MODE", c)
        print(f"refresh {mv} {s:.0f}s", flush=True)
    for t in ("account", "ledger_line"):
        _, s = q(f"ANALYZE FULL TABLE {SR_DB}.{t} WITH SYNC MODE", c)
        print(f"analyze {t} {s:.0f}s", flush=True)


def ch_load():
    ch = CH()
    for ddl in S.CH_DDL: ch.command(ddl)
    # ClickHouse pulls the rows itself through the mysql() table function, so these credentials are sent to
    # the ClickHouse service as part of the SQL text. Use a temporary user with SELECT on SR_DB only
    # (SR_READ_USER / SR_READ_PASSWORD) and drop it after loading.
    user = os.environ.get("SR_READ_USER", os.environ["SR_USER"])
    pwd = os.environ.get("SR_READ_PASSWORD", os.environ.get("SR_PASSWORD", "")) if "SR_READ_USER" in os.environ \
        else os.environ.get("SR_PASSWORD", "")
    src = (f"mysql('{os.environ['SR_HOST']}:{os.environ.get('SR_PORT', '9030')}', '{SR_DB}', '{{t}}', "
           f"'{user}', '{pwd}')")
    acols = "tenant_id, account_id, account_type_id, name, full_name, parent_account_id, level1_name, level2_name, status, version"
    ch.command(f"TRUNCATE TABLE {CH_DB}.account")
    ch.command(f"INSERT INTO {CH_DB}.account ({acols}) SELECT {acols} FROM {src.format(t='account')}")
    cols = ",".join(c for c in S.LINE_COLS if c != "attrs")
    ch.command(f"TRUNCATE TABLE {CH_DB}.ledger_line")
    for lo in range(1, ROWS + 1, SEGMENT):
        hi = min(lo + SEGMENT - 1, ROWS)
        ms = ch.command(f"INSERT INTO {CH_DB}.ledger_line ({cols}, attrs) SELECT {cols}, '{{}}' "
                        f"FROM {src.format(t='ledger_line')} WHERE txn_id >= {lo} AND txn_id <= {hi}",
                        settings={"max_execution_time": 3600})
        print(f"ch lines {lo}-{hi} {ms/1000:.0f}s", flush=True)
    # Start ClickHouse from fully merged parts, its best case for FINAL.
    ms = ch.command(f"OPTIMIZE TABLE {CH_DB}.ledger_line FINAL", settings={"max_execution_time": 3600})
    print(f"ch optimize final {ms/1000:.0f}s", flush=True)


def check():
    sql = "SELECT count(*), sum(amount), count(DISTINCT tenant_id) FROM {db}.ledger_line{final} WHERE tenant_id <> %d" % S.CANARY
    sr_rows = q(sql.format(db=SR_DB, final=""))[0][0]
    ch_rows = CH().query(sql.format(db=CH_DB, final=" FINAL"))[0][0]
    a_sr = q(f"SELECT count(*) FROM {SR_DB}.account")[0][0][0]
    a_ch = CH().query(f"SELECT count() FROM {CH_DB}.account FINAL")[0][0][0]
    print("starrocks ", sr_rows, "accounts", a_sr)
    print("clickhouse", ch_rows, "accounts", a_ch)
    same = [str(x) for x in sr_rows] == [str(x) for x in ch_rows] and int(a_sr) == int(a_ch)
    print("identical:", same)
    return same


if __name__ == "__main__":
    {"sr_gen": sr_gen, "sr_imv": sr_imv, "ch_load": ch_load, "check": check}[sys.argv[1]]()
