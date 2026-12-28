# meterline

**Can you trust the usage numbers before you bill, forecast or compute margin on them?** meterline takes a
Kafka-style stream of inference usage events (one per request: customer, model, tokens in and out, GPU time) and
turns it into billable usage per day, customer and model. On the way it checks the things that quietly break
metering in a consumption business:

- **offset gaps**: ranges the consumer never read. Found per partition against the broker's end offsets and
  re-read from the retained log.
- **redelivery**: the same offset read twice after a rebalance, kept once.
- **producer retries and corrections**: several events for one request. One row per `request_id`, and the highest
  `producer_seq` wins, so a corrected token count replaces a stream that was cut early, even when the correction
  arrives first. Look-alike requests with different ids (same customer, model and tokens, seconds apart) are both
  billed.
- **late events**: bucketed by when the request ran, not when the event arrived. Anything that lands after its day
  closed (02:00 UTC next day) is listed as a restatement of that closed day.
- **schema drift and bad records**: a known renamed field (`completion_tokens`) is mapped, model names with the wrong
  casing are fixed, and anything else (unknown field, missing customer, negative counts) is quarantined with a
  reason instead of being billed as zero.
- **events that never reached the topic**: requests per model-hour in the ledger are compared with the gateway's own
  request counter (cumulative, scraped every minute, the way a Prometheus or OpenTelemetry counter is). Counter
  restarts are handled like `increase()` does, so a pod restart is not a false alarm. A shortfall is flagged with
  an estimate of the revenue that was not billed.
- **unit economics**: revenue against GPU cost per model and day, on the reconciled numbers.

Standard library Python and SQLite. No services, no keys. An Airflow DAG (`dags/meterline_daily.py`) runs the same
steps as tasks.

![demo](docs/demo.gif)

> **Synthetic data only.** Customers, requests, prices and GPU costs are invented. Model names are public open-weight
> model names used as labels; the prices next to them are not anyone's real price list. Each demo world is a small
> slice (12 accounts, 3 days, about 25k requests), so the dollar amounts are small; read the percentages.

Real output of `docs/demo.sh` (seed 7), not edited:

```text
$ meterline demo --seed 7
wrote synthetic world to world/ (seed 7, 24,145 true requests)

$ meterline run world
meterline run: 24,541 events delivered, 24,072 billable requests, days 2026-12-01 to 2026-12-03

Stream
  offset gaps      2 ranges, 140 offsets never read; replayed 140 from the broker
                   partition 1: offsets 4476..4525
                   partition 3: offsets 2839..2928
  redelivered      336 events read twice at the same offset, kept once
  same request     252 extra copies dropped by request_id (152 corrections: later count wins)
  schema drift     751 events used completion_tokens, mapped; 13 model names fixed by casing
  quarantined      21 events (21 requests not billable until fixed)
                     14  missing customer
                      7  negative count

Late events (bucketed by when the request ran, restated after the day closed)
  2026-12-01  25 late requests  restates the closed day by $0.08
  2026-12-02  19 late requests  restates the closed day by $0.03
  2026-12-03  20 late requests  restates the closed day by $0.05

Gateway counters vs ledger (requests per model-hour)
  counter restarts qwen3-32b at 2026-12-02T13:53Z, qwen3-32b at 2026-12-03T23:02Z (handled as resets)
  MISSING  gpt-oss-120b   2026-12-01T09Z  counter  123  ledger   72  short  51  ~$0.08 not billed
  These never reached the topic, so replay can't fix them. Revenue at risk ~$0.08.

Unit economics by model (revenue vs GPU cost, invented prices)
  deepseek-v3    revenue      $10.85  gpu      $2.46  margin  77.3%
  gpt-oss-120b   revenue      $16.13  gpu      $6.34  margin  60.7%
  llama-3.3-70b  revenue      $35.61  gpu      $4.08  margin  88.5%
  qwen3-32b      revenue       $6.48  gpu      $0.64  margin  90.1%

Billable revenue $69.08   (sum-what-arrived job says $68.34, -1.07%)
```

## Results

Scored against the generator's ground truth (true revenue per day, customer and model, plus a label for every
injected fault). The baseline is a typical first version: sum every event that arrived, bucket by arrival day, skip
rows that don't parse. Full write-up in [eval/REPORT.md](eval/REPORT.md).

| set | worlds | meterline cell error | baseline cell error | lost model-hours flagged (more than 3 events) | flags that were real loss | gaps found exactly |
| --- | --- | --- | --- | --- | --- | --- |
| dev (built against) | 5 | 0.41% | 2.96% | 13/13 | 13/13 | 5/5 |
| held-out, first run | 10 | 2.85% | 4.61% | 42/42 | 42/42 | 10/10 |
| held-out, after adding one alias | 10 | 0.42% | 4.61% | 42/42 | 42/42 | 10/10 |

Cell error is the sum of absolute revenue errors over every (day, customer, model) cell, as a share of true revenue.

What the numbers mean, plainly:

- The held-out worlds used harder fault rates and a renamed field the code had never seen (`gen_tokens`). On the
  first run meterline quarantined those events (2.6% of revenue) with the reason "missing output_tokens (unknown
  field: gen_tokens)" instead of billing them as zero. That is most of the 2.85%. After passing
  `--output-alias gen_tokens` the error drops to 0.42%.
- What is left is revenue meterline can't bill and says so: requests that never reached the topic (0.22% of revenue
  on held-out; its own at-risk estimate was 0.22%) and quarantined bad records (0.20%). Outside those, the largest
  per-world gap between meterline and truth was 0.004% of revenue (a correction event that was itself corrupted, so
  the earlier, smaller count was billed).
- The baseline's total can look close (it double counts redeliveries and misses gaps, and the two partly cancel),
  but per cell it is off by 3% to 5%, and nothing tells you where.
- Model-hours with 1 to 3 missing requests are under the counter tolerance on purpose and are not flagged (6 of 48
  on held-out).

## Limits

- Synthetic worlds from one generator. The pipeline and the generator were written by the same person, so dev
  numbers say little; the held-out set changed fault rates and added an unseen alias, but it is still the same
  generator. Real streams will have failure modes this doesn't model.
- The Airflow DAG has not been run on a real Airflow deployment. Tests check that it imports without Airflow and that
  its task order matches the pipeline. Each task recomputes from the landed files to stay idempotent; a production
  version would persist tables between tasks.
- No real Kafka client. The broker is a retained JSONL log with partitions and offsets; replay reads from it.
- The counter check works per model-hour, so it can't say which customer lost events, only how many and roughly
  what they were worth.
- A late correction restates the whole request's revenue for the closed day, not only the difference.

## Use

```bash
pip install -e ".[dev]"
meterline demo --seed 7 --out world      # synthetic world: delivered events, broker log, counters, prices
meterline run world                       # checks + billable usage
meterline run world --json                # same, machine readable
meterline run world --output-alias gen_tokens   # after you've looked at a quarantined batch
meterline dag                             # task order used by the Airflow DAG
pytest -q                                 # 24 tests
python eval/run_eval.py dev               # or: heldout, heldout --alias=gen_tokens
```

## Layout

- `src/meterline/gen.py`: synthetic world and ground truth
- `src/meterline/pipeline.py`: the steps (ingest, find_gaps, replay_gaps, normalize, dedupe, assign_days, rollup,
  reconcile_counters, economics)
- `src/meterline/cli.py`: CLI and report
- `dags/meterline_daily.py`: Airflow TaskFlow DAG, daily at 02:30 UTC
- `eval/`: scorer, raw results, REPORT.md

MIT licensed. Not affiliated with any inference provider.
