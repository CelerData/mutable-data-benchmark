"""Build results/summary.json from results/raw/rt.jsonl: for each engine, the median across runs
of every reported percentile.  usage: python3 summarize.py"""
import json, os, statistics

HERE = os.path.dirname(os.path.abspath(__file__))
runs = [json.loads(l) for l in open(os.path.join(HERE, "results", "raw", "rt.jsonl")) if l.strip()]
med = statistics.median
out = {}
for eng in sorted({r["engine"] for r in runs}):
    rs = [r for r in runs if r["engine"] == eng]
    queries = {}
    for k in rs[0]["queries"]:
        queries[k] = {m: {p: med([r["queries"][k][m][p] for r in rs]) for p in ("p50", "p95", "p99")}
                      for m in ("server_ms", "client_ms")}
        queries[k]["server_ms_missing"] = sum(r["queries"][k].get("server_ms_missing", 0) for r in rs)
        queries[k]["samples"] = sum(r["queries"][k]["server_ms"]["n"] for r in rs)
    out[eng] = {
        "runs": len(rs),
        "rows_written_per_run": [r.get("rows_written") for r in rs],
        "write_errors": sum(r["write_errors"] for r in rs),
        "visibility_ms": {k: {p: med([r["visibility_ms"][k][p] for r in rs]) for p in ("p50", "p95")}
                          for k in rs[0]["visibility_ms"]},
        "refresh_s": {k: {p: med([r["refresh_s"][k][p] for r in rs]) for p in ("p50", "p95")}
                      for k in rs[0].get("refresh_s", {})},
        "queries": queries,
    }
with open(os.path.join(HERE, "results", "summary.json"), "w") as f:
    json.dump(out, f, indent=1)
print(json.dumps(out, indent=1))
