"""Score meterline and the sum-what-arrived baseline against ground truth on synthetic worlds.

  python eval/run_eval.py dev        seeds 1-5, default faults (used while building)
  python eval/run_eval.py heldout    seeds 101-110, harder faults incl. a schema alias the code has never seen

Writes eval/<set>.json and prints a table. Ground truth (truth.json) is only read here, never by the pipeline.
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from meterline import gen, pipeline  # noqa: E402

SETS = {
    "dev": dict(seeds=range(1, 6), faults=gen.FaultConfig()),
    "heldout": dict(seeds=range(101, 111), faults=gen.FaultConfig(
        redeliver_ranges=6, producer_retry_rate=0.008, correction_rate=0.01, consumer_gaps=4,
        producer_loss_bursts=4, late_rate=0.01, corrupt_rate=0.003, alias_rate=0.05,
        alias_names=("completion_tokens", "gen_tokens"), counter_resets=4, twin_rate=0.03)),
}


def score(seed: int, faults: gen.FaultConfig, aliases: tuple = ()) -> dict:
    with tempfile.TemporaryDirectory() as d:
        w = Path(d)
        truth = gen.generate(gen.World(seed=seed, faults=faults), w)
        run = pipeline.Run(w, extra_aliases=aliases).run_all()
        naive = pipeline.naive(w)
        pred = run.cells()
        true = {k: v["revenue"] for k, v in truth["cells"].items()}
        T = truth["revenue_total"]

        def cell_err(p):
            keys = set(true) | set(p)
            return sum(abs(p.get(k, 0) - true.get(k, 0)) for k in keys) / T * 100

        # producer loss: model-hours flagged missing vs model-hours that truly lost events
        lost = {tuple(k.split("|")): n for k, n in truth["lost_by_model_hour"].items()}
        flagged = {(f["model"], f["hour"]) for f in run.counter_flags if f["kind"] == "missing_upstream"}
        big = {k for k, n in lost.items() if n > pipeline.COUNTER_TOL_ABS}
        reset_hours = {(m, t[:13]) for t, m in truth["counter_resets"]}
        gaps_true = sorted(tuple(g) for g in truth["consumer_gaps"])
        rr = truth["request_revenue"]
        lost_rev = sum(rr[i] for i in truth["producer_lost_ids"])
        q_rev = sum(rr.get(i, 0.0) for i in run.quarantined_only)
        unexplained = run.total_revenue() - (T - lost_rev - q_rev)
        return {
            "seed": seed,
            "true_revenue": round(T, 4),
            "meterline_total_err_pct": round((run.total_revenue() - T) / T * 100, 3),
            "naive_total_err_pct": round((sum(naive.values()) - T) / T * 100, 3),
            "meterline_cell_err_pct": round(cell_err(pred), 3),
            "naive_cell_err_pct": round(cell_err(naive), 3),
            "gaps_found_exact": sorted(tuple(g) for g in run.gaps) == gaps_true,
            "lost_hours_true": len(lost), "lost_hours_big": len(big),
            "lost_hours_flagged": len(flagged),
            "lost_flag_hits": len(flagged & set(lost)),
            "lost_big_recall": (len(flagged & big) / len(big)) if big else None,
            "lost_flag_precision": (len(flagged & set(lost)) / len(flagged)) if flagged else None,
            "false_alarms_in_reset_hours": len((flagged - set(lost)) & reset_hours),
            "quarantined_requests": run.notes["quarantined_requests"],
            "quarantine_reasons": {r[0]: r[1] for r in run.db.execute(
                "SELECT reason, COUNT(*) FROM quarantine GROUP BY reason")},
            "late_true": len(set(truth["late_ids"])),
            "late_restated": sum(r["n"] for r in run.restatements()),
            "requests_true": truth["requests"],
            "requests_ledger": run.db.execute("SELECT COUNT(*) FROM req").fetchone()[0],
            "producer_lost_requests": len(truth["producer_lost_ids"]),
            "lost_revenue_pct": round(lost_rev / T * 100, 3),
            "quarantined_revenue_pct": round(q_rev / T * 100, 3),
            "unexplained_err_pct": round(unexplained / T * 100, 4),
            "at_risk_estimate_pct": round(sum(f["revenue_at_risk"] for f in run.counter_flags) / T * 100, 3),
        }


def main(name: str, aliases: tuple = (), tag: str = ""):
    cfg = SETS[name]
    rows = [score(s, cfg["faults"], aliases) for s in cfg["seeds"]]
    out = Path(__file__).parent / f"{name}{tag}.json"
    out.write_text(json.dumps(rows, indent=1))
    print(f"{'seed':>5} {'ml tot%':>8} {'nv tot%':>8} {'ml cell%':>9} {'nv cell%':>9} gaps  lost(big) flagged hits  prec  q")
    for r in rows:
        rec = "-" if r["lost_big_recall"] is None else f"{r['lost_big_recall']:.2f}"
        pr = "-" if r["lost_flag_precision"] is None else f"{r['lost_flag_precision']:.2f}"
        print(f"{r['seed']:>5} {r['meterline_total_err_pct']:>8.3f} {r['naive_total_err_pct']:>8.3f} "
              f"{r['meterline_cell_err_pct']:>9.3f} {r['naive_cell_err_pct']:>9.3f} {str(r['gaps_found_exact'])[0]}    "
              f"{r['lost_hours_true']:>3}({r['lost_hours_big']})    {r['lost_hours_flagged']:>3}  {r['lost_flag_hits']:>3}  "
              f"{pr:>4}  {r['quarantined_requests']}  recall_big={rec}  lost%={r['lost_revenue_pct']} q%={r['quarantined_revenue_pct']} unexpl%={r['unexplained_err_pct']}")
    n = len(rows)
    agg = {k: sum(r[k] for r in rows) / n for k in
           ["meterline_total_err_pct", "naive_total_err_pct", "meterline_cell_err_pct", "naive_cell_err_pct"]}
    big = sum(r["lost_hours_big"] for r in rows)
    hits_big = sum(round((r["lost_big_recall"] or 0) * r["lost_hours_big"]) for r in rows)
    fl = sum(r["lost_hours_flagged"] for r in rows); hits = sum(r["lost_flag_hits"] for r in rows)
    print("mean", {k: round(v, 3) for k, v in agg.items()})
    print(f"lost model-hours with >{pipeline.COUNTER_TOL_ABS} events: {hits_big}/{big} flagged; "
          f"all flags {hits}/{fl} were real loss; gaps exact {sum(r['gaps_found_exact'] for r in rows)}/{n}")
    return rows


if __name__ == "__main__":
    args = sys.argv[1:]
    al = tuple(a.split("=", 1)[1] for a in args if a.startswith("--alias="))
    names = [a for a in args if not a.startswith("--")]
    main(names[0] if names else "dev", al, "_alias_" + "_".join(al) if al else "")
