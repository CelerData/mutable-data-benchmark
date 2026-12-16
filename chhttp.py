"""Minimal ClickHouse HTTP client (stdlib only). Settings come from environment variables:
CH_HOST, CH_PORT (default 8443), CH_USER (default 'default'), CH_PASSWORD, CH_DB (default bench_mut)."""
import base64, json, os, time, urllib.parse, urllib.request

DB = os.environ.get("CH_DB", "bench_mut")


class CH:
    def __init__(self):
        self.base = f"https://{os.environ['CH_HOST']}:{os.environ.get('CH_PORT', '8443')}/"
        tok = f"{os.environ.get('CH_USER', 'default')}:{os.environ.get('CH_PASSWORD', '')}"
        self.auth = "Basic " + base64.b64encode(tok.encode()).decode()

    def _post(self, sql, body=None, settings=None, timeout=3600):
        params = dict(settings or {})
        if body is not None:
            params["query"] = sql
            data = body
        else:
            data = sql.encode()
        url = self.base + ("?" + urllib.parse.urlencode(params) if params else "")
        req = urllib.request.Request(url, data=data, headers={"Authorization": self.auth})
        t0 = time.time()
        with urllib.request.urlopen(req, timeout=timeout) as r:
            out = r.read().decode()
            summary = json.loads(r.headers.get("X-ClickHouse-Summary") or "{}")
        return out, (time.time() - t0) * 1000, summary

    def query(self, sql, settings=None):
        """Return (rows, client_ms, server_ms); server_ms is None if the server reported no elapsed time."""
        out, ms, summ = self._post(sql + " FORMAT JSONCompact", settings=settings)
        rows = json.loads(out)["data"] if out.strip() else []
        ns = int(summ.get("elapsed_ns") or 0)
        return rows, ms, (ns / 1e6 if ns else None)

    def command(self, sql, settings=None):
        _, ms, _ = self._post(sql, settings=settings); return ms

    def insert_tsv(self, table, columns, lines, settings=None):
        """lines: list of tab-separated strings."""
        sql = f"INSERT INTO {table} ({','.join(columns)}) FORMAT TabSeparated"
        _, ms, _ = self._post(sql, body=("\n".join(lines) + "\n").encode(), settings=settings)
        return ms
