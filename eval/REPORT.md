# meterline eval

## Setup

Each world is generated from a seed: 12 accounts, 3 days, about 34k true requests in the eval worlds (the demo uses
the same generator). The generator writes the true revenue per (day, customer, model) and a label for every injected
fault. The pipeline never reads the truth file.

Faults injected: consumer offset gaps (still on the broker), redelivered offset ranges, producer retries, correction
events (seq 2 with the final output count), late arrivals (3 to 30 hours), schema drift (renamed output field),
corrupt records (negative tokens, unknown model casing, missing customer), producer-side loss bursts (events that
never reached the topic), gateway counter restarts, and legit look-alike requests.

Baseline: sum every event that arrived, bucket by arrival day, skip rows that don't parse.

## Order of work

1. Built the pipeline and tests against the dev set (seeds 1 to 5, default fault rates).
2. Froze the code: commit `5946db2` ("freeze before held-out").
3. Ran the held-out set once (seeds 101 to 110): roughly double the fault rates, 4 counter restarts per world, 3x the
   look-alike requests, and a renamed field the code had never seen (`gen_tokens`). Raw output:
   `heldout_first_run_raw.json`.
4. The first run's "unexplained error" column was wrong because the truth file only priced a subset of requests, so
   quarantined `gen_tokens` requests showed as unexplained. I fixed the scorer (truth now prices every request) and
   re-scored. The pipeline code did not change between the two, and every pipeline number (totals, cell errors,
   flags) is identical: `heldout.json`, `heldout_first_run_rescored.txt`.
5. Added a `--output-alias` option (the fix a person would make after reading the quarantine reason) and ran held-out
   again with `--alias=gen_tokens`: `heldout_alias_gen_tokens.json`, `heldout_with_alias.txt`. This is reported
   separately because it was made after seeing the held-out result.

## Results (means over worlds)

| | dev (5) | held-out first run (10) | held-out + alias (10) |
| --- | --- | --- | --- |
| meterline total revenue error | -0.41% | -2.85% | -0.42% |
| baseline total revenue error | -2.39% | -3.49% | -3.49% |
| meterline cell error | 0.41% | 2.85% | 0.42% |
| baseline cell error | 2.96% | 4.61% | 4.61% |
| revenue in quarantine (flagged, not billed) | 0.09% | 2.62% | 0.20% |
| revenue that never reached the topic | 0.32% | 0.22% | 0.22% |
| meterline's own at-risk estimate for that | 0.29% | 0.22% | 0.22% |
| largest unexplained error in any world | 0.0001% | 0.0043% | 0.0013% |
| lost model-hours (more than 3 events) flagged | 13/13 | 42/42 | 42/42 |
| missing-upstream flags that were real loss | 13/13 | 42/42 | 42/42 |
| false alarms in counter-restart hours | 0 | 0 | 0 |
| offset gaps found exactly | 5/5 | 10/10 | 10/10 |

"Unexplained" means meterline's total minus (true revenue minus lost revenue minus revenue of quarantined requests).
The small held-out residual comes from correction events that were themselves corrupted and quarantined, so the
earlier, smaller count was billed.

Model-hours with 1 to 3 lost requests are below the counter tolerance (3 requests or 1%) and are not flagged:
6 of 48 lost model-hours on held-out.

## Honest limits

Same generator for dev and held-out, written by the same person as the pipeline. Held-out changes rates and adds one
unseen alias, which is a weaker test than real data. No real Kafka, no real Airflow run, invented prices. The
late-arrival label in the truth file counts arrivals 3 or more hours late, which is not the same thing as arriving
after the day closed, so there is no separate late-event score; late handling shows up in the per-day cell error.
