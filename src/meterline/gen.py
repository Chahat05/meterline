"""Synthetic inference-usage world: true requests, a Kafka-like log with real-world faults, gateway counters.

Everything here is invented. Model names are public open-weight model names, but every price, GPU cost,
customer and request is made up. The generator writes a ground-truth file that only the eval reads.

Files written to a world folder:
  delivered.jsonl      what the consumer actually received (with duplicates, gaps, corruptions)
  broker_log.jsonl     the full retained topic log (what a replay can re-read, by partition and offset)
  broker_state.json    end offsets per partition (what a consumer can ask the broker)
  counters.jsonl       gateway request counters per model, cumulative, sampled every minute (resets on restart)
  prices.json          price per million tokens and GPU cost per model
  truth.json           ground truth for the eval only (true revenue per cell, fault labels)
"""
from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc

# Invented prices (USD per 1M tokens) and invented GPU cost per GPU-hour. Not anyone's real price list.
PRICES = {
    "llama-3.3-70b": {"in": 0.60, "out": 0.80, "gpu_hr": 2.40},
    "qwen3-32b": {"in": 0.25, "out": 0.45, "gpu_hr": 1.60},
    "deepseek-v3": {"in": 0.90, "out": 1.70, "gpu_hr": 4.80},
    "gpt-oss-120b": {"in": 0.15, "out": 0.60, "gpu_hr": 3.20},
}
MODEL_SPEED = {"llama-3.3-70b": 1.0, "qwen3-32b": 0.55, "deepseek-v3": 1.6, "gpt-oss-120b": 0.8}


@dataclass
class FaultConfig:
    redeliver_ranges: int = 3          # consumer re-reads an offset range after a rebalance (same offsets twice)
    producer_retry_rate: float = 0.004  # producer retries a send: same request, same seq, new offset
    correction_rate: float = 0.006      # a second event for a request with corrected output tokens (seq 2)
    consumer_gaps: int = 2              # offset ranges the consumer skipped (still on the broker)
    producer_loss_bursts: int = 2       # bursts where events never reached the topic
    late_rate: float = 0.004            # events that arrive 3 to 30 hours after they happened
    corrupt_rate: float = 0.0015        # negative tokens / unknown model / missing customer
    alias_rate: float = 0.03            # producer v2 renamed output_tokens (schema drift)
    alias_names: tuple = ("completion_tokens",)
    counter_resets: int = 2             # gateway pod restarts (counter goes back to 0)
    twin_rate: float = 0.01             # legit look-alike requests: same customer/model/tokens seconds apart


@dataclass
class World:
    seed: int
    days: int = 3
    customers: int = 12
    base_rate: float = 4.0  # mean requests per customer per minute, before the daily curve
    start: datetime = field(default_factory=lambda: datetime(2026, 12, 1, tzinfo=UTC))
    faults: FaultConfig = field(default_factory=FaultConfig)
    partitions: int = 4


def iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def revenue(model: str, tin: int, tout: int, status: str) -> float:
    if status != "ok":
        return 0.0
    p = PRICES[model]
    return (tin * p["in"] + tout * p["out"]) / 1e6


def _partition(customer: str, n: int) -> int:
    return sum(ord(c) for c in customer) % n


def generate(world: World, out: Path) -> dict:
    rng = random.Random(world.seed)
    f = world.faults
    out.mkdir(parents=True, exist_ok=True)
    customers = [f"acct_{i:03d}" for i in range(1, world.customers + 1)]
    mix = {c: rng.sample(list(PRICES), k=rng.randint(1, 3)) for c in customers}
    weight = {c: rng.lognormvariate(0, 0.8) for c in customers}

    # 1) true requests
    reqs = []
    total_min = world.days * 24 * 60
    rid = 0
    for m in range(total_min):
        t0 = world.start + timedelta(minutes=m)
        hour = t0.hour
        curve = 0.45 + 0.55 * math.sin(math.pi * ((hour - 6) % 24) / 24) ** 2
        for c in customers:
            lam = world.base_rate * weight[c] * curve / 6
            k = _poisson(rng, lam)
            for _ in range(k):
                model = rng.choice(mix[c])
                tin = max(1, int(rng.lognormvariate(8.3, 1.0)))
                tout = max(1, int(rng.lognormvariate(6.3, 0.8)))
                status = "ok" if rng.random() > 0.02 else "error"
                if status == "error":
                    tout = 0
                gpu_ms = int((tin * 0.012 + tout * 0.9) * MODEL_SPEED[model] * rng.uniform(0.8, 1.25)) + 20
                rid += 1
                t = t0 + timedelta(seconds=rng.uniform(0, 59.99))
                reqs.append({"request_id": f"req_{world.seed}_{rid:07d}", "customer": c, "model": model,
                             "input_tokens": tin, "output_tokens": tout, "gpu_ms": gpu_ms, "status": status,
                             "event_time": t})
                if rng.random() < f.twin_rate:  # a real, separate request that looks the same
                    rid += 1
                    reqs.append({**reqs[-1], "request_id": f"req_{world.seed}_{rid:07d}",
                                 "event_time": t + timedelta(seconds=rng.uniform(0.5, 4))})
    reqs.sort(key=lambda r: r["event_time"])

    # 2) producer emissions (corrections, retries, schema drift, corruption, late arrival)
    emissions = []  # each: dict payload + ingest_time + labels
    labels = {"corrections": [], "producer_retries": [], "late": [], "corrupt": [], "alias": [],
              "producer_lost": [], "twins": 0}
    truth_final = {}
    for r in reqs:
        final = dict(r)
        seqs = [dict(r, producer_seq=1)]
        if r["status"] == "ok" and rng.random() < f.correction_rate:
            # first event under-reported output (stream cut early), seq 2 carries the final count
            first = dict(r, producer_seq=1, output_tokens=max(1, int(r["output_tokens"] * rng.uniform(0.2, 0.8))))
            seqs = [first, dict(r, producer_seq=2)]
            labels["corrections"].append(r["request_id"])
        truth_final[r["request_id"]] = final
        for s in seqs:
            delay = rng.uniform(0.05, 2.5)
            if rng.random() < f.late_rate:
                delay = rng.uniform(3 * 3600, 30 * 3600)
                labels["late"].append(r["request_id"])
            e = {"payload": s, "ingest_time": r["event_time"] + timedelta(seconds=delay)}
            emissions.append(e)
            if rng.random() < f.producer_retry_rate:
                emissions.append({"payload": dict(s), "ingest_time": e["ingest_time"] + timedelta(seconds=rng.uniform(0.2, 3))})
                labels["producer_retries"].append(r["request_id"])

    # producer loss bursts: a window where one model's events never reach the topic
    lost_ids = set()
    for _ in range(f.producer_loss_bursts):
        model = rng.choice(list(PRICES))
        start = world.start + timedelta(minutes=rng.randint(60, total_min - 120))
        end = start + timedelta(minutes=rng.randint(4, 25))
        for e in emissions:
            p = e["payload"]
            if p["model"] == model and start <= p["event_time"] < end:
                lost_ids.add(p["request_id"])
    labels["producer_lost"] = sorted(lost_ids)
    emissions = [e for e in emissions if e["payload"]["request_id"] not in lost_ids]

    # wire format: schema drift and corruption
    wire = []
    for e in emissions:
        p = dict(e["payload"])
        p["event_time"] = iso(p["event_time"])
        p["schema"] = 1
        if rng.random() < f.alias_rate:
            alias = rng.choice(list(f.alias_names))
            p[alias] = p.pop("output_tokens")
            p["schema"] = 2
            labels["alias"].append(p["request_id"])
        if rng.random() < f.corrupt_rate:
            kind = rng.choice(["neg_tokens", "unknown_model", "no_customer"])
            if kind == "neg_tokens":
                p["input_tokens"] = -abs(p["input_tokens"])
            elif kind == "unknown_model":
                p["model"] = p["model"].upper().replace("-", "_")
            else:
                p["customer"] = None
            labels["corrupt"].append(p["request_id"])
        wire.append({"payload": p, "ingest_time": e["ingest_time"]})
    wire.sort(key=lambda e: e["ingest_time"])

    # 3) broker log: partition by customer key (corrupt customer=None goes to partition 0)
    log = {i: [] for i in range(world.partitions)}
    for e in wire:
        part = _partition(e["payload"]["customer"] or "", world.partitions)
        rec = {"partition": part, "offset": len(log[part]), "ingest_time": iso(e["ingest_time"]),
               "value": e["payload"]}
        log[part].append(rec)

    # 4) consumer delivery: gaps (skipped ranges) and redelivered ranges
    delivered = []
    gaps = []
    redeliveries = []
    gap_set = set()
    for _ in range(f.consumer_gaps):
        part = rng.randrange(world.partitions)
        if len(log[part]) < 500:
            continue
        s = rng.randint(100, len(log[part]) - 300)
        n = rng.randint(20, 160)
        gaps.append([part, s, s + n - 1])
        gap_set.update((part, o) for o in range(s, s + n))
    for part, recs in log.items():
        for rec in recs:
            if (part, rec["offset"]) not in gap_set:
                delivered.append(rec)
    for _ in range(f.redeliver_ranges):
        part = rng.randrange(world.partitions)
        if len(log[part]) < 500:
            continue
        s = rng.randint(50, len(log[part]) - 200)
        n = rng.randint(30, 150)
        redeliveries.append([part, s, s + n - 1])
        for rec in log[part][s:s + n]:
            if (part, rec["offset"]) not in gap_set:
                delivered.append(dict(rec))
    delivered.sort(key=lambda r: (r["ingest_time"], r["partition"], r["offset"]))

    # 5) gateway counters: cumulative requests per model, sampled each minute, with resets
    counters = []
    reset_at = sorted(world.start + timedelta(minutes=rng.randint(30, total_min - 30)) for _ in range(f.counter_resets))
    reset_models = [rng.choice(list(PRICES)) for _ in reset_at]
    by_min = {}
    for r in reqs:
        key = (r["model"], int((r["event_time"] - world.start).total_seconds() // 60))
        by_min[key] = by_min.get(key, 0) + 1
    for model in PRICES:
        val = 0
        for m in range(total_min + 1):
            t = world.start + timedelta(minutes=m)
            for ra, rm in zip(reset_at, reset_models):
                if rm == model and t - timedelta(minutes=1) < ra <= t:
                    val = 0  # restart: increments since the last scrape are lost with the old process
            counters.append({"model": model, "ts": iso(t), "requests_total": val})
            val += by_min.get((model, m), 0)

    # 6) truth
    cells = {}
    for r in truth_final.values():
        day = r["event_time"].strftime("%Y-%m-%d")
        k = f"{day}|{r['customer']}|{r['model']}"
        c = cells.setdefault(k, {"requests": 0, "revenue": 0.0, "gpu_ms": 0})
        c["requests"] += 1
        c["revenue"] += revenue(r["model"], r["input_tokens"], r["output_tokens"], r["status"])
        c["gpu_ms"] += r["gpu_ms"]
    lost_by_hour = {}
    for rid_ in lost_ids:
        r = truth_final[rid_]
        k = f"{r['model']}|{r['event_time'].strftime('%Y-%m-%dT%H')}"
        lost_by_hour[k] = lost_by_hour.get(k, 0) + 1
    truth = {"seed": world.seed, "cells": cells, "requests": len(reqs),
             "revenue_total": sum(c["revenue"] for c in cells.values()),
             "consumer_gaps": gaps, "redelivered_ranges": redeliveries,
             "counter_resets": [[iso(a), m] for a, m in zip(reset_at, reset_models)],
             "lost_by_model_hour": lost_by_hour,
             "late_ids": labels["late"], "corrections": labels["corrections"],
             "producer_retries": labels["producer_retries"], "corrupt_ids": labels["corrupt"],
             "alias_ids": labels["alias"], "producer_lost_ids": labels["producer_lost"],
             "alias_names": list(f.alias_names),
             "request_revenue": {i: revenue(truth_final[i]["model"], truth_final[i]["input_tokens"],
                                            truth_final[i]["output_tokens"], truth_final[i]["status"])
                                 for i in truth_final}}

    _jsonl(out / "delivered.jsonl", delivered)
    _jsonl(out / "broker_log.jsonl", [r for p in log.values() for r in p])
    (out / "broker_state.json").write_text(json.dumps({"topic": "inference.usage",
        "end_offsets": {str(p): len(v) for p, v in log.items()}}, indent=1))
    _jsonl(out / "counters.jsonl", counters)
    (out / "prices.json").write_text(json.dumps(PRICES, indent=1))
    (out / "truth.json").write_text(json.dumps(truth))
    return truth


def _poisson(rng: random.Random, lam: float) -> int:
    l, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= l:
            return k
        k += 1


def _jsonl(path: Path, rows) -> None:
    with path.open("w") as fh:
        for r in rows:
            fh.write(json.dumps(r, separators=(",", ":")) + "\n")
