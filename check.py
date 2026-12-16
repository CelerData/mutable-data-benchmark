"""With no writes running, check that every query form returns the same rows.
usage: python3 check.py [N]   (default 60, the same tenant lists rt.py uses; needs both engines loaded)"""
import sys
import queries as Q
from sr import conn, DB as SR_DB
from chhttp import CH

n = int(sys.argv[1]) if len(sys.argv) > 1 else 60
c = conn(); cur = c.cursor(); cur.execute("SET enable_query_cache=false")
for mv in ("imv_s", "imv_m"): cur.execute(f"REFRESH MATERIALIZED VIEW {SR_DB}.{mv} WITH SYNC MODE")
ch = CH(); ok = True
for t in Q.params(n):
    for name, raw, imv, chq in (("QS", Q.qs_raw, Q.qs_imv, Q.qs_ch), ("QM", Q.qm_raw, Q.qm_imv, Q.qm_ch)):
        cur.execute(raw(t)); a = Q.normalize(cur.fetchall())
        cur.execute(imv(t)); b = Q.normalize(cur.fetchall())
        d = Q.normalize(ch.query(chq(t), settings=Q.CH_SETTINGS)[0])
        same = a == b == d; ok &= same
        print(name, "rows", len(a), "raw==imv", a == b, "raw==clickhouse", a == d, flush=True)
print("all identical:", ok)
sys.exit(0 if ok else 1)
