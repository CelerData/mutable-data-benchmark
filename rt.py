"""Read/write test: queries run while rows are being upserted.

usage: python3 rt.py sr|ch SECONDS [run_label]

Write load (same on both engines): WRITERS threads, each sending batches of BATCH rows as a Poisson
process at RATE batches/s. 80% of rows overwrite an existing key with a new amount and transaction
type; 20% are new keys. Default 32 x 0.3125 x 1000 = 10,000 rows/s.
  StarRocks: Stream Load with merge commit (server-side batching, synchronous: visible on return).
  ClickHouse: INSERT with async_insert=1, wait_for_async_insert=1 (server-side batching, synchronous).

Freshness: a canary row is written every second to a separate tenant; a probe polls every 100 ms
and records when the row is visible in the base table (and, on StarRocks, in each MV).
StarRocks MVs are refreshed back to back (REFRESH ... WITH SYNC MODE) for the whole run.

Queries: one client thread, round robin over the query forms, tenant lists from queries.params().
"""
import json, os, random, statistics, sys, threading, time, urllib.parse, urllib.request, base64, uuid
import queries as Q, schema as S
from sr import conn, last_query_profile, pct, DB as SR_DB
from chhttp import CH, DB as CH_DB

ENGINE, DUR = sys.argv[1], int(sys.argv[2])
LABEL = sys.argv[3] if len(sys.argv) > 3 else time.strftime("%H%M%S")
WRITERS = int(os.environ.get("WRITERS", 32)); RATE = float(os.environ.get("RATE", 0.3125))
BATCH = int(os.environ.get("BATCH", 1000)); POOL = int(os.environ.get("POOL", 500000))
NPARAMS = int(os.environ.get("NPARAMS", 60)); BATCH_MS = os.environ.get("BATCH_MS", "500")
MAX_INFLIGHT = int(os.environ.get("MAX_INFLIGHT", 8))
WARMUP = 15

log = {"sent": {}, "seen": {"base": {}, "imv_s": {}, "imv_m": {}}, "refresh": {"imv_s": [], "imv_m": []},
       "writes": 0, "rows": 0, "write_ms": [], "werr": 0, "werr_msg": ""}
lock = threading.Lock()


# ---------- engine adapters ----------
class SR:
    def __init__(self):
        self.url = f"https://{os.environ['SR_HOST']}:{os.environ.get('SR_HTTP_PORT', '443')}/api/{SR_DB}/ledger_line/_stream_load"
        tok = f"{os.environ['SR_USER']}:{os.environ.get('SR_PASSWORD', '')}"
        self.auth = "Basic " + base64.b64encode(tok.encode()).decode()

    def reset(self):
        c = conn(); cur = c.cursor()
        cur.execute(f"DELETE FROM {SR_DB}.ledger_line WHERE tenant_id = {S.CANARY}")
        for mv in ("imv_s", "imv_m"): cur.execute(f"REFRESH MATERIALIZED VIEW {SR_DB}.{mv} WITH SYNC MODE")
        cur.execute(f"SELECT tenant_id, txn_id, line_seq, txn_date, account_id, account_type_id, offset_account_id "
                    f"FROM {SR_DB}.ledger_line WHERE txn_id % 199 = 3 ORDER BY txn_id LIMIT {POOL}")
        return [tuple(str(x) for x in r) for r in cur.fetchall()]

    def write(self, lines):
        body = ("\n".join(lines) + "\n").encode()  # trailing newline: merge commit concatenates requests
        h = {"Authorization": self.auth, "Expect": "100-continue", "column_separator": "\\t",
             "columns": ",".join(S.LINE_COLS), "enable_merge_commit": "true", "merge_commit_async": "false",
             "merge_commit_interval_ms": BATCH_MS, "merge_commit_parallel": "3"}
        req = urllib.request.Request(self.url, data=body, headers=h, method="PUT")
        opener = urllib.request.build_opener(_KeepAuthRedirect())
        r = json.loads(opener.open(req, timeout=60).read().decode())
        if r.get("Status") != "Success": raise RuntimeError(r.get("Message", str(r))[:200])

    def probe(self, cur):
        out = {}
        cur.execute(f"SELECT txn_id FROM {SR_DB}.ledger_line WHERE tenant_id = {S.CANARY}"); out["base"] = {int(r[0]) for r in cur.fetchall()}
        cur.execute(f"SELECT sum(line_cnt) FROM {SR_DB}.imv_s WHERE tenant_id = {S.CANARY}"); out["imv_s"] = cur.fetchall()[0][0]
        cur.execute(f"SELECT sum(line_cnt) FROM {SR_DB}.imv_m WHERE tenant_id = {S.CANARY}"); out["imv_m"] = cur.fetchall()[0][0]
        return {k: (v if isinstance(v, set) else int(v or 0)) for k, v in out.items()}

    forms = [("QS_raw", Q.qs_raw), ("QS_imv", Q.qs_imv), ("QM_raw", Q.qm_raw), ("QM_imv", Q.qm_imv)]


class _KeepAuthRedirect(urllib.request.HTTPRedirectHandler):
    """Stream Load answers with a 307 to a backend node; keep the body on redirect, and the
    Authorization header only when the new location is HTTPS."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        h = dict(req.header_items())
        if urllib.parse.urlparse(newurl).scheme != "https":
            h = {k: v for k, v in h.items() if k.lower() != "authorization"}
        return urllib.request.Request(newurl, data=req.data, headers=h, method=req.get_method())


class ClickHouse:
    def __init__(self): self.c = CH()

    def reset(self):
        self.c.command(f"DELETE FROM {CH_DB}.ledger_line WHERE tenant_id = {S.CANARY}")
        rows, _, _ = self.c.query(f"SELECT tenant_id, txn_id, line_seq, txn_date, account_id, account_type_id, offset_account_id "
                                  f"FROM {CH_DB}.ledger_line WHERE txn_id % 199 = 3 ORDER BY txn_id LIMIT {POOL}")
        return [tuple(str(x) for x in r) for r in rows]

    def write(self, lines):
        CH().insert_tsv(f"{CH_DB}.ledger_line", S.LINE_COLS, lines,
                        settings={"async_insert": 1, "wait_for_async_insert": 1, "async_insert_busy_timeout_ms": BATCH_MS})

    def probe(self, _cur):
        rows, _, _ = self.c.query(f"SELECT txn_id FROM {CH_DB}.ledger_line WHERE tenant_id = {S.CANARY}")
        return {"base": {int(r[0]) for r in rows}}

    forms = [("QS_ch", Q.qs_ch), ("QM_ch", Q.qm_ch)]


E = SR() if ENGINE == "sr" else ClickHouse()


def line(t, tid, ls, d, acct, atype, offset, ttype, amt):
    v = time.time_ns() // 1000
    return "\t".join(map(str, [t, tid, ls, d, ttype, acct, atype, offset, 1, "Counterparty-1", 1, amt, amt, "USD", 0, "rt", "{}", v]))


def account_type(a): return {0: 10, 1: 13, 2: 14, 3: 11, 4: 12, 5: 5, 6: 6, 7: 7, 8: 8}.get(a % 10, 9)


# ---------- threads ----------
def writer(wid, pool, stop):
    """Open loop: batches are released on a Poisson schedule and sent in their own threads, so a slow
    write does not lower the offered rate. At most MAX_INFLIGHT batches per writer are outstanding."""
    r = random.Random(1000 + wid); nid = 10**12 + wid * 10**9; nxt = time.time()
    slots = threading.Semaphore(MAX_INFLIGHT); ths = []

    def send(lines):
        t0 = time.time()
        try:
            E.write(lines)
            with lock: log["write_ms"].append((time.time() - t0) * 1000); log["writes"] += 1; log["rows"] += len(lines)
        except Exception as ex:
            with lock: log["werr"] += 1; log["werr_msg"] = log["werr_msg"] or str(ex)[:200]
        finally:
            slots.release()

    while True:
        nxt += r.expovariate(RATE)
        if nxt >= stop: break
        time.sleep(max(0, nxt - time.time()))
        lines = []
        for _ in range(BATCH):
            amt = r.randint(10**6, 10**10); ttype = r.randint(1, 5)
            if r.random() < 0.8:
                t, tid, ls, d, acct, at, off = r.choice(pool)
                lines.append(line(t, tid, ls, d, acct, at, off, ttype, amt))
            else:
                nid += 1; acct = r.randint(1, 300)
                d = f"2026-10-{r.randint(1, 31):02d}"
                lines.append(line(1000000 + r.randint(1, 200), nid, 1, d, acct, account_type(acct), (acct * 7) % 300 + 1, ttype, amt))
        if not slots.acquire(blocking=False):
            with lock: log["dropped"] = log.get("dropped", 0) + 1   # client could not keep up; counted, not sent
            continue
        t = threading.Thread(target=send, args=(lines,)); t.start(); ths.append(t)
    [t.join() for t in ths]


def canary(stop):
    """One canary row per second. Each send runs in its own thread so a slow write does not delay the next."""
    def send(k):
        ts = time.time()
        try:
            E.write([line(S.CANARY, k, 1, "2026-10-15", 1, 10, 8, 1, 1000)])
            with lock: log["sent"][k] = ts
        except Exception as ex:
            with lock: log["werr"] += 1; log["werr_msg"] = log["werr_msg"] or "canary: " + str(ex)[:200]
    k, nxt, ths = 0, time.time(), []
    while time.time() < stop - 10:
        k += 1; t = threading.Thread(target=send, args=(k,)); t.start(); ths.append(t)
        nxt += 1; time.sleep(max(0, nxt - time.time()))
    [t.join() for t in ths]


def prober(stop):
    cur = conn().cursor() if ENGINE == "sr" else None
    while time.time() < stop:
        now = time.time()
        try:
            for key, val in E.probe(cur).items():
                # base: exact set of visible canary ids; MVs: count of canary rows aggregated so far
                for k in (val if isinstance(val, set) else range(1, val + 1)): log["seen"][key].setdefault(k, now)
        except Exception: pass
        time.sleep(0.1)


def refresher(mv, stop):
    c = conn(); cur = c.cursor()
    while time.time() < stop:
        t0 = time.time(); cur.execute(f"REFRESH MATERIALIZED VIEW {SR_DB}.{mv} WITH SYNC MODE"); log["refresh"][mv].append(time.time() - t0)


qlat = {}
def querier(stop):
    time.sleep(WARMUP)
    ps = Q.params(NPARAMS)
    if ENGINE == "sr":
        cur = conn().cursor(); cur.execute("SET enable_query_cache=false"); cur.execute("SET enable_profile=true")
    i = 0
    while time.time() < stop:
        t = ps[i % len(ps)]; i += 1
        for name, fn in E.forms:
            if time.time() >= stop: break
            t0 = time.time()
            if ENGINE == "sr":
                cur.execute(fn(t)); cur.fetchall(); e2e = (time.time() - t0) * 1000; srv, _ = last_query_profile(cur)
            else:
                _, e2e, srv = E.c.query(fn(t), settings=Q.CH_SETTINGS)
            d = qlat.setdefault(name, {"srv": [], "e2e": [], "srv_missing": 0})
            d["e2e"].append(e2e)
            if srv: d["srv"].append(srv)      # no server time (profile or summary unavailable): skip, count it
            else: d["srv_missing"] += 1


def summary(xs):
    return {"n": len(xs), "p50": round(pct(xs, .5)), "p95": round(pct(xs, .95)), "p99": round(pct(xs, .99))} if xs else None


if __name__ == "__main__":
    pool = E.reset()
    stop = time.time() + DUR
    th = [threading.Thread(target=writer, args=(i, pool, stop)) for i in range(WRITERS)]
    th += [threading.Thread(target=f, args=(stop,)) for f in (canary, prober, querier)]
    if ENGINE == "sr": th += [threading.Thread(target=refresher, args=(mv, stop)) for mv in ("imv_s", "imv_m")]
    t0 = time.time(); [x.start() for x in th]; [x.join() for x in th]; el = time.time() - t0
    vis = {}
    for key, seen in log["seen"].items():
        xs = [(seen[k] - log["sent"][k]) * 1000 for k in log["sent"] if k in seen]
        if xs: vis[key] = summary(xs) | {"sent": len(log["sent"])}
    out = {"engine": ENGINE, "run": LABEL, "secs": round(el), "rows_written": log["rows"], "rows_per_s": round(log["rows"] / DUR),
           "offered_rows_per_s": round(WRITERS * RATE * BATCH), "dropped_batches": log.get("dropped", 0), "write_errors": log["werr"], "write_err_msg": log["werr_msg"], "write_ms": summary(log["write_ms"]),
           "visibility_ms": vis, "queries": {k: {"server_ms": summary(v["srv"]), "server_ms_missing": v["srv_missing"], "client_ms": summary(v["e2e"])} for k, v in qlat.items()},
           "refresh_s": {k: {"n": len(v), "p50": round(statistics.median(v), 2), "p95": round(pct(v, .95), 2)} for k, v in log["refresh"].items() if v},
           "config": {"writers": WRITERS, "rate": RATE, "batch": BATCH, "batch_ms": BATCH_MS}, "ts": time.strftime("%Y-%m-%d %H:%M:%S")}
    d = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results", "raw"); os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "rt.jsonl"), "a") as f: f.write(json.dumps(out) + "\n")
    print(json.dumps(out, indent=1))
