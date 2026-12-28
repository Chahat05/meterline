import json
from datetime import datetime, timedelta, timezone

from meterline import gen, pipeline

UTC = timezone.utc


def _mini(tmp_path, delivered, log=None, counters=None, end=None):
    """Hand-built world for one behaviour at a time."""
    (tmp_path / "prices.json").write_text(json.dumps(gen.PRICES))
    log = log if log is not None else delivered
    with (tmp_path / "delivered.jsonl").open("w") as f:
        for r in delivered:
            f.write(json.dumps(r) + "\n")
    with (tmp_path / "broker_log.jsonl").open("w") as f:
        for r in log:
            f.write(json.dumps(r) + "\n")
    parts = {}
    for r in log:
        parts[r["partition"]] = max(parts.get(r["partition"], 0), r["offset"] + 1)
    (tmp_path / "broker_state.json").write_text(json.dumps({"end_offsets": {str(k): v for k, v in (end or parts).items()}}))
    with (tmp_path / "counters.jsonl").open("w") as f:
        for c in counters or []:
            f.write(json.dumps(c) + "\n")
    return pipeline.Run(tmp_path).run_all()


def ev(off, rid, tout=100, seq=1, part=0, et="2026-12-01T10:00:00.000000Z", it=None, **kw):
    v = {"request_id": rid, "producer_seq": seq, "customer": "acct_001", "model": "qwen3-32b",
         "input_tokens": 1000, "output_tokens": tout, "gpu_ms": 50, "status": "ok", "event_time": et, "schema": 1}
    v.update(kw)
    return {"partition": part, "offset": off, "ingest_time": it or et, "value": v}


def rev(tin, tout):
    return (tin * gen.PRICES["qwen3-32b"]["in"] + tout * gen.PRICES["qwen3-32b"]["out"]) / 1e6


def test_same_offset_twice_counts_once(tmp_path):
    r = _mini(tmp_path, [ev(0, "a"), ev(0, "a"), ev(1, "b")], log=[ev(0, "a"), ev(1, "b")])
    assert r.notes["offset_redeliveries"] == 1
    assert abs(r.total_revenue() - 2 * rev(1000, 100)) < 1e-12


def test_producer_retry_new_offset_counts_once(tmp_path):
    r = _mini(tmp_path, [ev(0, "a"), ev(1, "a")])
    assert r.db.execute("SELECT COUNT(*) FROM req").fetchone()[0] == 1


def test_correction_later_seq_wins_even_if_it_arrives_first(tmp_path):
    r = _mini(tmp_path, [ev(0, "a", tout=500, seq=2), ev(1, "a", tout=120, seq=1)])
    assert abs(r.total_revenue() - rev(1000, 500)) < 1e-12
    assert r.notes["corrections_applied"] == 1


def test_lookalike_requests_with_different_ids_are_both_billed(tmp_path):
    r = _mini(tmp_path, [ev(0, "a"), ev(1, "b", et="2026-12-01T10:00:01.000000Z")])
    assert abs(r.total_revenue() - 2 * rev(1000, 100)) < 1e-12


def test_offset_gap_is_found_and_replayed(tmp_path):
    log = [ev(i, f"r{i}") for i in range(10)]
    delivered = [e for e in log if e["offset"] not in (4, 5, 6)]
    r = _mini(tmp_path, delivered, log=log)
    assert r.gaps == [(0, 4, 6)]
    assert r.notes["replayed"] == 3
    assert abs(r.total_revenue() - 10 * rev(1000, 100)) < 1e-12


def test_gap_at_the_tail_uses_broker_end_offset(tmp_path):
    log = [ev(i, f"r{i}") for i in range(6)]
    r = _mini(tmp_path, log[:4], log=log)
    assert r.gaps == [(0, 4, 5)]


def test_alias_field_is_mapped(tmp_path):
    e = ev(0, "a"); e["value"]["completion_tokens"] = e["value"].pop("output_tokens")
    r = _mini(tmp_path, [e])
    assert r.notes["alias_fixed"] == 1 and abs(r.total_revenue() - rev(1000, 100)) < 1e-12


def test_unknown_alias_is_quarantined_not_billed_as_zero(tmp_path):
    e = ev(0, "a"); e["value"]["gen_tokens"] = e["value"].pop("output_tokens")
    r = _mini(tmp_path, [e])
    assert r.total_revenue() == 0
    reason = r.db.execute("SELECT reason FROM quarantine").fetchone()[0]
    assert "gen_tokens" in reason


def test_model_name_casing_is_fixed(tmp_path):
    r = _mini(tmp_path, [ev(0, "a", model="QWEN3_32B")])
    assert r.notes["model_fixed"] == 1 and r.total_revenue() > 0


def test_negative_and_missing_customer_quarantined(tmp_path):
    r = _mini(tmp_path, [ev(0, "a", input_tokens=-5), ev(1, "b", customer=None)])
    assert r.notes["quarantined"] == 2 and r.total_revenue() == 0


def test_errors_are_not_billed_but_gpu_counts(tmp_path):
    r = _mini(tmp_path, [ev(0, "a", status="error", output_tokens=0)])
    assert r.total_revenue() == 0
    assert r.db.execute("SELECT gpu_ms FROM usage_daily").fetchone()[0] == 50


def test_late_event_goes_to_its_own_day_and_is_restated(tmp_path):
    e = ev(0, "a", et="2026-12-01T23:59:00.000000Z", it="2026-12-02T09:00:00.000000Z")
    r = _mini(tmp_path, [e])
    assert r.db.execute("SELECT day FROM usage_daily").fetchone()[0] == "2026-12-01"
    rs = r.restatements()
    assert rs and rs[0]["day"] == "2026-12-01" and rs[0]["n"] == 1


def test_event_arriving_before_close_is_not_late(tmp_path):
    e = ev(0, "a", et="2026-12-01T23:59:00.000000Z", it="2026-12-02T01:30:00.000000Z")
    r = _mini(tmp_path, [e])
    assert r.restatements() == []


def _counters(model, per_min, start="2026-12-01T10:00:00", reset_at=None):
    t0 = datetime.fromisoformat(start).replace(tzinfo=UTC)
    out, val = [], 0
    for m, n in enumerate(per_min + [0]):
        if reset_at is not None and m == reset_at:
            val = 0
        out.append({"model": model, "ts": (t0 + timedelta(minutes=m)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                    "requests_total": val})
        val += n
    return out


def test_counter_shows_requests_the_ledger_never_got(tmp_path):
    delivered = [ev(i, f"r{i}", et=f"2026-12-01T10:{i:02d}:10.000000Z") for i in range(5)]
    c = _counters("qwen3-32b", [1] * 5 + [3] * 5)  # 20 requests happened, 5 arrived
    r = _mini(tmp_path, delivered, counters=c)
    flags = [f for f in r.counter_flags if f["kind"] == "missing_upstream"]
    assert len(flags) == 1 and flags[0]["missing"] == 15 and flags[0]["revenue_at_risk"] > 0


def test_counter_restart_is_not_a_false_alarm(tmp_path):
    delivered = [ev(i, f"r{i}", et=f"2026-12-01T10:{i:02d}:10.000000Z") for i in range(30)]
    c = _counters("qwen3-32b", [1] * 30, reset_at=20)
    r = _mini(tmp_path, delivered, counters=c)
    assert not [f for f in r.counter_flags if f["kind"] == "missing_upstream"]


def test_small_differences_within_tolerance(tmp_path):
    delivered = [ev(i, f"r{i}", et=f"2026-12-01T10:{i:02d}:10.000000Z") for i in range(10)]
    c = _counters("qwen3-32b", [1] * 10 + [2])  # 12 counted, 10 in ledger: under the 3-request tolerance
    r = _mini(tmp_path, delivered, counters=c)
    assert r.counter_flags == []


def test_naive_double_counts_redelivery(tmp_path):
    _mini(tmp_path, [ev(0, "a"), ev(0, "a")], log=[ev(0, "a")])
    assert abs(sum(pipeline.naive(tmp_path).values()) - 2 * rev(1000, 100)) < 1e-12
