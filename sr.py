"""Shared helpers. Connection settings come from environment variables only:
SR_HOST, SR_PORT (default 9030), SR_HTTP_PORT (default 443, used by Stream Load),
SR_USER, SR_PASSWORD, SR_DB (default bench_mut)."""
import os, re, time
import pymysql

DB = os.environ.get("SR_DB", "bench_mut")


def conn(db=True):
    return pymysql.connect(
        host=os.environ["SR_HOST"], port=int(os.environ.get("SR_PORT", "9030")),
        user=os.environ["SR_USER"], password=os.environ.get("SR_PASSWORD", ""),
        database=DB if db else None, autocommit=True,
        connect_timeout=30, read_timeout=3600, write_timeout=3600)


def q(sql, c=None):
    """Run one statement, return (rows, seconds)."""
    own = c is None
    c = c or conn()
    try:
        cur = c.cursor(); t0 = time.time(); cur.execute(sql)
        rows = cur.fetchall(); return rows, time.time() - t0
    finally:
        if own: c.close()


_UNIT = {"h": 3600000, "m": 60000, "s": 1000, "ms": 1, "us": 0.001, "ns": 1e-6}


def profile_total_ms(profile):
    """Server-side query time from the '- Total:' line of a query profile, e.g. '1s273ms'."""
    m = re.search(r"- Total: ([^\n]+)", profile)
    s = m.group(1).strip() if m else ""
    return sum(float(v) * _UNIT[u] for v, u in re.findall(r"([\d.]+)(ms|us|ns|s|m|h)", s))


def last_query_profile(cur, tries=8):
    """Return (server_ms, max BackendNum) for the last query on this cursor (needs enable_profile=true)."""
    cur.execute("SELECT last_query_id()"); qid = cur.fetchall()[0][0]
    for _ in range(tries):
        try:
            cur.execute(f"SELECT get_query_profile('{qid}')"); p = cur.fetchall()[0][0]
            be = [int(x) for x in re.findall(r"BackendNum:\s*(\d+)", p)]
            return profile_total_ms(p), (max(be) if be else None)
        except Exception:
            time.sleep(0.3)
    return None, None


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int((len(xs) - 1) * p))]
