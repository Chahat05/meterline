"""meterline pipeline: Kafka-style usage events in, billable usage and checks out. SQLite, standard library only.

Steps (same order as the Airflow DAG in dags/meterline_daily.py):
  ingest -> find_gaps -> replay_gaps -> normalize -> dedupe -> assign_days -> rollup
         -> reconcile_counters -> economics -> report
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
KNOWN_OUTPUT_ALIASES = ("output_tokens", "completion_tokens")
CLOSE_AFTER = timedelta(hours=2)  # a day's numbers close at 02:00 UTC the next day
COUNTER_TOL_ABS, COUNTER_TOL_REL = 3, 0.01


def parse_ts(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


class Run:
    def __init__(self, world: Path, db: str = ":memory:", extra_aliases: tuple = ()):
        self.world = Path(world)
        self.aliases = KNOWN_OUTPUT_ALIASES + tuple(extra_aliases)
        self.db = sqlite3.connect(db)
        self.db.row_factory = sqlite3.Row
        self.prices = json.loads((self.world / "prices.json").read_text())
        self.notes: dict = {}

    # 1 ------------------------------------------------------------------
    def ingest(self):
        self.db.executescript("""
        CREATE TABLE raw(partition INT, off INT, ingest_time TEXT, value TEXT, source TEXT);
        """)
        rows = []
        with (self.world / "delivered.jsonl").open() as fh:
            for line in fh:
                r = json.loads(line)
                rows.append((r["partition"], r["offset"], r["ingest_time"], json.dumps(r["value"]), "stream"))
        self.db.executemany("INSERT INTO raw VALUES (?,?,?,?,?)", rows)
        self.notes["delivered"] = len(rows)

    # 2 ------------------------------------------------------------------
    def find_gaps(self):
        """Offsets the consumer never saw, per partition, up to the broker's end offset."""
        end = json.loads((self.world / "broker_state.json").read_text())["end_offsets"]
        gaps = []
        for p, end_off in end.items():
            seen = {r[0] for r in self.db.execute("SELECT DISTINCT off FROM raw WHERE partition=?", (int(p),))}
            start = None
            for o in range(int(end_off)):
                if o not in seen and start is None:
                    start = o
                elif o in seen and start is not None:
                    gaps.append((int(p), start, o - 1)); start = None
            if start is not None:
                gaps.append((int(p), start, int(end_off) - 1))
        self.gaps = gaps
        self.notes["gaps"] = gaps

    # 3 ------------------------------------------------------------------
    def replay_gaps(self):
        """Re-read missing ranges from the broker (the log is still retained), like seeking a consumer back."""
        want = defaultdict(set)
        for p, s, e in self.gaps:
            want[p].update(range(s, e + 1))
        got = []
        if want:
            with (self.world / "broker_log.jsonl").open() as fh:
                for line in fh:
                    r = json.loads(line)
                    if r["offset"] in want.get(r["partition"], ()):
                        got.append((r["partition"], r["offset"], r["ingest_time"], json.dumps(r["value"]), "replay"))
        self.db.executemany("INSERT INTO raw VALUES (?,?,?,?,?)", got)
        self.notes["replayed"] = len(got)

    # 4 ------------------------------------------------------------------
    def normalize(self):
        """Parse, map known schema aliases, fix recoverable model-name casing, quarantine the rest."""
        self.db.executescript("""
        CREATE TABLE ev(partition INT, off INT, ingest_time TEXT, request_id TEXT, seq INT, customer TEXT,
                        model TEXT, tin INT, tout INT, gpu_ms INT, status TEXT, event_time TEXT, fixed TEXT);
        CREATE TABLE quarantine(partition INT, off INT, request_id TEXT, reason TEXT, value TEXT);
        """)
        # exact redelivery: same partition+offset read twice; keep one copy
        rows = self.db.execute("SELECT partition, off, MIN(ingest_time) it, value, COUNT(*) n FROM raw "
                               "GROUP BY partition, off").fetchall()
        self.notes["offset_redeliveries"] = sum(r["n"] - 1 for r in rows)
        known = set(self.prices)
        canon = {m.lower().replace("_", "-").replace(".", ""): m for m in known}
        ev, q, fixed_alias, fixed_model = [], [], 0, 0
        for r in rows:
            v = json.loads(r["value"])
            fixed = []
            out_tok = None
            for a in self.aliases:
                if a in v:
                    out_tok = v[a]
                    if a != "output_tokens":
                        fixed.append(f"alias:{a}"); fixed_alias += 1
                    break
            model = v.get("model")
            if model not in known and isinstance(model, str):
                key = model.lower().replace("_", "-").replace(".", "")
                if key in canon:
                    model = canon[key]; fixed.append("model_case"); fixed_model += 1
            reason = None
            if out_tok is None:
                reason = "missing output_tokens (unknown field: " + ",".join(sorted(set(v) - _KNOWN_FIELDS)) + ")"
            elif not v.get("customer"):
                reason = "missing customer"
            elif model not in known:
                reason = f"unknown model {model!r}"
            elif (v.get("input_tokens") or 0) < 0 or out_tok < 0 or (v.get("gpu_ms") or 0) < 0:
                reason = "negative count"
            if reason:
                q.append((r["partition"], r["off"], v.get("request_id"), reason, r["value"]))
                continue
            ev.append((r["partition"], r["off"], r["it"], v["request_id"], v.get("producer_seq", 1), v["customer"],
                       model, v["input_tokens"], out_tok, v["gpu_ms"], v["status"], v["event_time"], ",".join(fixed)))
        self.db.executemany("INSERT INTO ev VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", ev)
        self.db.executemany("INSERT INTO quarantine VALUES (?,?,?,?,?)", q)
        self.notes.update(alias_fixed=fixed_alias, model_fixed=fixed_model, quarantined=len(q))

    # 5 ------------------------------------------------------------------
    def dedupe(self):
        """One row per request: highest producer_seq wins (a correction replaces the first count);
        same seq sent twice (producer retry) keeps the earliest. Look-alike requests with different ids stay."""
        self.db.executescript("""
        CREATE TABLE req AS
        SELECT * FROM (
          SELECT ev.*, ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY seq DESC, ingest_time, partition, off) rn,
                 COUNT(*) OVER (PARTITION BY request_id) copies,
                 MAX(seq) OVER (PARTITION BY request_id) maxseq
          FROM ev) WHERE rn = 1;
        """)
        n_ev = self.db.execute("SELECT COUNT(*) FROM ev").fetchone()[0]
        n_req = self.db.execute("SELECT COUNT(*) FROM req").fetchone()[0]
        self.notes["dropped_copies"] = n_ev - n_req
        self.notes["corrections_applied"] = self.db.execute("SELECT COUNT(*) FROM req WHERE maxseq > 1").fetchone()[0]
        # requests whose only surviving events were quarantined: known to exist, not billable yet
        qids = {r[0] for r in self.db.execute("SELECT DISTINCT request_id FROM quarantine WHERE request_id IS NOT NULL")}
        have = {r[0] for r in self.db.execute("SELECT request_id FROM req")}
        self.quarantined_only = qids - have
        self.notes["quarantined_requests"] = len(self.quarantined_only)

    # 6 ------------------------------------------------------------------
    def assign_days(self):
        """Bucket by when the request happened, not when the event arrived. Anything that arrived after its day
        closed (02:00 UTC next day) becomes a restatement of that closed day, listed separately."""
        self.db.execute("CREATE INDEX req_id ON req(request_id)")
        self.db.execute("ALTER TABLE req ADD COLUMN day TEXT")
        self.db.execute("ALTER TABLE req ADD COLUMN late INT")
        upd = []
        for r in self.db.execute("SELECT request_id, event_time, ingest_time FROM req").fetchall():
            et, it = parse_ts(r["event_time"]), parse_ts(r["ingest_time"])
            day = et.strftime("%Y-%m-%d")
            close = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=UTC) + timedelta(days=1) + CLOSE_AFTER
            upd.append((day, int(it > close), r["request_id"]))
        self.db.executemany("UPDATE req SET day=?, late=? WHERE request_id=?", upd)

    # 7 ------------------------------------------------------------------
    def rollup(self):
        p = self.prices
        self.db.execute("CREATE TABLE usage_daily(day TEXT, customer TEXT, model TEXT, requests INT, ok INT, "
                        "tin INT, tout INT, gpu_ms INT, revenue REAL, restated REAL)")
        rows = self.db.execute("""SELECT day, customer, model, COUNT(*) n, SUM(status='ok') ok,
              SUM(CASE WHEN status='ok' THEN tin ELSE 0 END) tin, SUM(CASE WHEN status='ok' THEN tout ELSE 0 END) tout,
              SUM(gpu_ms) g,
              SUM(CASE WHEN late=1 AND status='ok' THEN tin ELSE 0 END) ltin,
              SUM(CASE WHEN late=1 AND status='ok' THEN tout ELSE 0 END) ltout
            FROM req GROUP BY day, customer, model""").fetchall()
        ins = []
        for r in rows:
            pr = p[r["model"]]
            rev = (r["tin"] * pr["in"] + r["tout"] * pr["out"]) / 1e6
            rest = (r["ltin"] * pr["in"] + r["ltout"] * pr["out"]) / 1e6
            ins.append((r["day"], r["customer"], r["model"], r["n"], r["ok"], r["tin"], r["tout"], r["g"], rev, rest))
        self.db.executemany("INSERT INTO usage_daily VALUES (?,?,?,?,?,?,?,?,?,?)", ins)

    # 8 ------------------------------------------------------------------
    def reconcile_counters(self):
        """Compare requests per model-hour in the ledger with the gateway's own counter.
        Counter increase per hour handles restarts the way Prometheus increase() does: a drop means reset."""
        samples = defaultdict(list)
        with (self.world / "counters.jsonl").open() as fh:
            for line in fh:
                r = json.loads(line)
                samples[r["model"]].append((parse_ts(r["ts"]), r["requests_total"]))
        counter_hour = defaultdict(int)
        resets = []
        for model, ss in samples.items():
            ss.sort()
            for (t0, v0), (t1, v1) in zip(ss, ss[1:]):
                inc = v1 - v0 if v1 >= v0 else v1  # reset: count from zero
                if v1 < v0:
                    resets.append((model, t1.strftime("%Y-%m-%dT%H:%M")))
                counter_hour[(model, t0.strftime("%Y-%m-%dT%H"))] += inc
        ledger_hour = defaultdict(int)
        rev_hour = defaultdict(float)
        p = self.prices
        for r in self.db.execute("SELECT model, event_time, status, tin, tout FROM req"):
            k = (r["model"], r["event_time"][:13])
            ledger_hour[k] += 1
            if r["status"] == "ok":
                rev_hour[k] += (r["tin"] * p[r["model"]]["in"] + r["tout"] * p[r["model"]]["out"]) / 1e6
        # quarantined-only requests did happen; count them as present for the counter check (model may be unknown)
        qval = {r["request_id"]: r["value"] for r in self.db.execute("SELECT request_id, value FROM quarantine")}
        for rid in self.quarantined_only:
            v = json.loads(qval[rid])
            m = v.get("model")
            m = next((k for k in p if k.replace("-", "").replace(".", "") == str(m).lower().replace("_", "").replace("-", "").replace(".", "")), m)
            ledger_hour[(m, v["event_time"][:13])] += 1
        reset_hours = {(m, t[:13]) for m, t in resets}
        flags = []
        for k in sorted(set(counter_hour) | set(ledger_hour)):
            c, l = counter_hour.get(k, 0), ledger_hour.get(k, 0)
            tol = max(COUNTER_TOL_ABS, COUNTER_TOL_REL * c)
            if c - l > tol:
                per_req = rev_hour[k] / l if l else 0.0
                flags.append({"model": k[0], "hour": k[1], "counter": c, "ledger": l, "missing": c - l,
                              "kind": "missing_upstream", "revenue_at_risk": round((c - l) * per_req, 4)})
            elif l - c > tol:
                flags.append({"model": k[0], "hour": k[1], "counter": c, "ledger": l, "missing": c - l,
                              "kind": "counter_restart" if k in reset_hours else "ledger_surplus",
                              "revenue_at_risk": 0.0})
        self.counter_flags = flags
        self.notes["counter_resets_seen"] = resets

    # 9 ------------------------------------------------------------------
    def economics(self):
        p = self.prices
        out = []
        for r in self.db.execute("SELECT day, model, SUM(revenue) rev, SUM(gpu_ms) g FROM usage_daily "
                                 "GROUP BY day, model ORDER BY day, model"):
            cost = r["g"] / 3.6e6 * p[r["model"]]["gpu_hr"]
            out.append({"day": r["day"], "model": r["model"], "revenue": r["rev"], "gpu_cost": cost,
                        "margin": (r["rev"] - cost) / r["rev"] if r["rev"] else None})
        self.econ = out

    def run_all(self):
        for step in STEPS:
            getattr(self, step)()
        return self

    # results ------------------------------------------------------------
    def cells(self) -> dict:
        return {f"{r['day']}|{r['customer']}|{r['model']}": r["revenue"]
                for r in self.db.execute("SELECT day, customer, model, revenue FROM usage_daily")}

    def total_revenue(self) -> float:
        return self.db.execute("SELECT COALESCE(SUM(revenue),0) FROM usage_daily").fetchone()[0]

    def restatements(self) -> list:
        return [dict(r) for r in self.db.execute(
            "SELECT day, ROUND(SUM(restated),4) restated, (SELECT COUNT(*) FROM req WHERE late=1 AND req.day=u.day) n "
            "FROM usage_daily u GROUP BY day HAVING SUM(restated) > 0 ORDER BY day")]


_KNOWN_FIELDS = {"request_id", "producer_seq", "customer", "model", "input_tokens", "output_tokens", "gpu_ms",
                 "status", "event_time", "schema"}
STEPS = ["ingest", "find_gaps", "replay_gaps", "normalize", "dedupe", "assign_days", "rollup",
         "reconcile_counters", "economics"]


def naive(world: Path) -> dict:
    """A typical first version: sum every event that arrived, bucket by arrival day, skip rows that don't parse."""
    prices = json.loads((Path(world) / "prices.json").read_text())
    cells = defaultdict(float)
    with (Path(world) / "delivered.jsonl").open() as fh:
        for line in fh:
            r = json.loads(line)
            v = r["value"]
            if v.get("model") not in prices or v.get("status") != "ok" or "output_tokens" not in v or not v.get("customer"):
                continue
            day = r["ingest_time"][:10]
            pr = prices[v["model"]]
            cells[f"{day}|{v['customer']}|{v['model']}"] += (v["input_tokens"] * pr["in"] + v["output_tokens"] * pr["out"]) / 1e6
    return dict(cells)
