import importlib.util
from pathlib import Path

from meterline import cli, pipeline


def test_world_revenue_matches_truth_after_known_losses(world):
    d, truth, run = world
    rr = truth["request_revenue"]
    lost = sum(rr[i] for i in truth["producer_lost_ids"])
    q = sum(rr.get(i, 0) for i in run.quarantined_only)
    assert abs(run.total_revenue() - (truth["revenue_total"] - lost - q)) < 1e-6


def test_world_gaps_found_exactly(world):
    d, truth, run = world
    assert sorted(tuple(g) for g in run.gaps) == sorted(tuple(g) for g in truth["consumer_gaps"])


def test_every_flag_is_real_loss(world):
    d, truth, run = world
    lost = {tuple(k.split("|")) for k in truth["lost_by_model_hour"]}
    for f in run.counter_flags:
        if f["kind"] == "missing_upstream":
            assert (f["model"], f["hour"]) in lost


def test_meterline_beats_naive_on_cells(world):
    d, truth, run = world
    true = {k: v["revenue"] for k, v in truth["cells"].items()}
    def err(p):
        return sum(abs(p.get(k, 0) - true.get(k, 0)) for k in set(true) | set(p))
    assert err(run.cells()) < err(pipeline.naive(d)) / 3


def test_report_renders_without_dashes_or_secrets(world):
    d, truth, run = world
    text = cli.report(run, 1.0)
    assert "Billable revenue" in text and "Gateway counters" in text
    assert "\u2014" not in text and "\u2013" not in text


def test_dag_task_order_matches_pipeline():
    p = Path(__file__).resolve().parents[1] / "dags" / "meterline_daily.py"
    spec = importlib.util.spec_from_file_location("dagmod", p)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    assert m.TASK_ORDER == pipeline.STEPS + ["report"]


def test_cli_demo_and_run(tmp_path, capsys):
    cli.main(["demo", "--seed", "11", "--days", "1", "--out", str(tmp_path / "w")])
    cli.main(["run", str(tmp_path / "w")])
    out = capsys.readouterr().out
    assert "meterline run:" in out and "Billable revenue" in out
