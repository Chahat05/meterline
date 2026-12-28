"""meterline CLI.

  meterline demo  --seed 7 --out world/     make a synthetic world (events, broker log, counters)
  meterline run   world/                    run the pipeline and print the checks
  meterline naive world/                    what a sum-what-arrived job would report, for comparison
  meterline dag                             print the task order the Airflow DAG uses
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import gen, pipeline


def money(x: float) -> str:
    return f"${x:,.2f}"


def report(run: pipeline.Run, naive_total: float | None = None) -> str:
    n = run.notes
    L = []
    days = [r[0] for r in run.db.execute("SELECT DISTINCT day FROM usage_daily ORDER BY day")]
    total = run.total_revenue()
    nreq = run.db.execute("SELECT COUNT(*) FROM req").fetchone()[0]
    L.append(f"meterline run: {n['delivered']:,} events delivered, {nreq:,} billable requests, days {days[0]} to {days[-1]}")
    L.append("")
    L.append("Stream")
    gaps = n["gaps"]
    if gaps:
        L.append(f"  offset gaps      {len(gaps)} ranges, {sum(e - s + 1 for _, s, e in gaps):,} offsets never read; "
                 f"replayed {n['replayed']:,} from the broker")
        for p, s, e in gaps:
            L.append(f"                   partition {p}: offsets {s}..{e}")
    else:
        L.append("  offset gaps      none")
    L.append(f"  redelivered      {n['offset_redeliveries']:,} events read twice at the same offset, kept once")
    L.append(f"  same request     {n['dropped_copies']:,} extra copies dropped by request_id "
             f"({n['corrections_applied']} corrections: later count wins)")
    L.append(f"  schema drift     {n['alias_fixed']:,} events used completion_tokens, mapped; "
             f"{n['model_fixed']} model names fixed by casing")
    q = run.db.execute("SELECT reason, COUNT(*) c FROM quarantine GROUP BY reason ORDER BY c DESC").fetchall()
    L.append(f"  quarantined      {n['quarantined']} events ({n['quarantined_requests']} requests not billable until fixed)")
    for r in q:
        L.append(f"                   {r['c']:>4}  {r['reason']}")
    L.append("")
    L.append("Late events (bucketed by when the request ran, restated after the day closed)")
    rs = run.restatements()
    if rs:
        for r in rs:
            L.append(f"  {r['day']}  {r['n']} late requests  restates the closed day by {money(r['restated'])}")
    else:
        L.append("  none")
    L.append("")
    L.append("Gateway counters vs ledger (requests per model-hour)")
    resets = n["counter_resets_seen"]
    if resets:
        L.append("  counter restarts " + ", ".join(f"{m} at {t}Z" for m, t in resets) + " (handled as resets)")
    flags = run.counter_flags
    miss = [f for f in flags if f["kind"] == "missing_upstream"]
    other = [f for f in flags if f["kind"] != "missing_upstream"]
    if miss:
        for f in miss:
            L.append(f"  MISSING  {f['model']:<14} {f['hour']}Z  counter {f['counter']:>4}  ledger {f['ledger']:>4}  "
                     f"short {f['missing']:>3}  ~{money(f['revenue_at_risk'])} not billed")
        L.append(f"  These never reached the topic, so replay can't fix them. Revenue at risk ~"
                 f"{money(sum(f['revenue_at_risk'] for f in miss))}.")
    else:
        L.append("  all model-hours match within tolerance")
    for f in other:
        L.append(f"  note     {f['model']:<14} {f['hour']}Z  ledger {f['ledger']} > counter {f['counter']}  ({f['kind']})")
    L.append("")
    L.append("Unit economics by model (revenue vs GPU cost, invented prices)")
    agg = {}
    for e in run.econ:
        a = agg.setdefault(e["model"], [0.0, 0.0])
        a[0] += e["revenue"]; a[1] += e["gpu_cost"]
    for m, (rev, cost) in sorted(agg.items()):
        mg = (rev - cost) / rev * 100 if rev else 0
        L.append(f"  {m:<14} revenue {money(rev):>11}  gpu {money(cost):>10}  margin {mg:5.1f}%")
    L.append("")
    L.append(f"Billable revenue {money(total)}" + (f"   (sum-what-arrived job says {money(naive_total)}, "
             f"{(naive_total - total) / total * 100:+.2f}%)" if naive_total is not None else ""))
    return "\n".join(L)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="meterline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("demo"); d.add_argument("--seed", type=int, default=7); d.add_argument("--out", default="world")
    d.add_argument("--days", type=int, default=3)
    r = sub.add_parser("run"); r.add_argument("world"); r.add_argument("--json", action="store_true")
    r.add_argument("--db", default=":memory:")
    r.add_argument("--output-alias", action="append", default=[],
                   help="extra field name that means output_tokens (after you've checked a quarantined batch)")
    nv = sub.add_parser("naive"); nv.add_argument("world")
    sub.add_parser("dag")
    a = ap.parse_args(argv)
    if a.cmd == "demo":
        t = gen.generate(gen.World(seed=a.seed, days=a.days), Path(a.out))
        print(f"wrote synthetic world to {a.out}/ (seed {a.seed}, {t['requests']:,} true requests)")
    elif a.cmd == "run":
        run = pipeline.Run(Path(a.world), a.db, tuple(a.output_alias)).run_all()
        if a.json:
            print(json.dumps({"notes": run.notes, "counter_flags": run.counter_flags, "econ": run.econ,
                              "restatements": run.restatements(), "total_revenue": run.total_revenue()},
                             indent=1, default=str))
        else:
            print(report(run, sum(pipeline.naive(Path(a.world)).values())))
    elif a.cmd == "naive":
        cells = pipeline.naive(Path(a.world))
        print(f"sum-what-arrived revenue {money(sum(cells.values()))} across {len(cells)} cells")
    elif a.cmd == "dag":
        print(" -> ".join(pipeline.STEPS + ["report"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
