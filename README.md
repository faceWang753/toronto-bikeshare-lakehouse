# Toronto Bike Share lakehouse

A streaming data pipeline that answers one question about Bike Share Toronto:
**how often does a rider arrive at a station and find no bike to rent, or no dock
to return to?**

It polls the public GBFS feed for all ~1,000 stations, publishes state changes to
Kafka (Redpanda), lands them in an Apache Iceberg table, and models
time-weighted availability with dbt on DuckDB.

```mermaid
flowchart LR
    feed["GBFS feed<br/>station_status<br/>(snapshot every ~5 s)"] --> producer
    producer["producer<br/>change detection<br/>+ data contract"] -->|station_status| kafka[(Redpanda)]
    producer -->|rejects| dlq[(station_status.dlq)]
    kafka --> sink["sink<br/>micro-batches,<br/>commit after write"]
    sink -->|invalid| dlq
    sink --> iceberg[("Iceberg<br/>raw.station_status<br/>partitioned by day")]
    info["GBFS feed<br/>station_information"] --> reference["reference<br/>hourly snapshot"] --> iceberg2[("Iceberg<br/>raw.station_information")]
    iceberg --> dbt["dbt + DuckDB<br/>dedupe, intervals,<br/>time-weighted marts"]
    iceberg2 --> dbt
    dbt --> dash["Streamlit dashboard"]
```

## Results from a 25-hour run

One run of the `collect` workflow on a GitHub-hosted runner, 4 to 5 December 2026:

| Measure | Value |
|---|---|
| Feed observed | 25.1 hours, 1,079 stations |
| State-change events published | 38,104 |
| Messages if every snapshot had been published | about 6.49 million (change detection sent 99.4% fewer) |
| Station-hours modelled | 26,652 |
| Share of station time with no bike to rent | 22.4% |
| Share of station time with no free dock | 5.1% |
| Iceberg `station_status` table | 38,858 rows, 693 snapshots, 1,126 data files, 7.1 MiB |

How to read these numbers:

- This is one winter day, so it says nothing about a typical summer week.
- 61 stations were empty for the whole window. They are more likely out of service for the season than in demand, and they pull the 22.4% figure up. `mart_station_reliability.availability_changes` counts how often a station's bike or dock count changed, which separates stations that sat untouched from ones that were emptied by riders.
- 16 stations had stopped reporting more than a day before the run started. The feed still lists them with old counts; they are left out of every figure except the station count.
- 1,126 data files for 7 MiB is the small-file problem. [Compaction](#compaction-and-snapshot-expiry) turns them into 11.

## Asking questions in plain English

Try it: <https://bikeshare-lakehouse-agent.streamlit.app/>. The page runs on the model's free tier, so it answers only a few live questions a day.

`src/bikeshare/agent` puts a small question-answering agent on top of the marts. It is
built with Google's Agent Development Kit and a Gemini model, and it has four tools:

| Tool | What it does |
|---|---|
| `list_tables` | Names the four tables the agent may read |
| `describe_table` | Returns the columns and types of one of them |
| `run_sql` | Runs one read-only query against DuckDB |
| `search_docs` | Retrieves passages from this README and `docs/data_dictionary.md` |

```bash
pip install -e '.[agent]'
export GEMINI_API_KEY=...        # a free-tier key from Google AI Studio works
make agent-index                 # embed the documents
make ask Q="Which large station is full most often?"
```

How the model is kept in bounds:

- **SQL is read-only by construction.** `run_sql` accepts a single `SELECT`, checked with
  DuckDB's own parser rather than a keyword filter. The connection is opened read-only
  with external access disabled, results are capped at 200 rows, and a query is
  interrupted after 10 seconds.
- **Definitions come from documents.** What "empty" means, why the percentages are
  time-weighted, and what the data cannot say are written down once in the data
  dictionary and retrieved by embedding similarity, with keyword search as the fallback
  when no API key is set.
- **Answers are checked against the data.** `evals/questions.yaml` holds 19 questions:
  14 with a reference query that is recomputed on the loaded data at grading time, 3
  answered from the documents, and 2 the agent should decline because the data does not
  contain the answer. Grading is deterministic and does not use a model as judge.

`make eval` runs the set and records, per question, the result, tool calls, tokens and
seconds in `evals/results/`. A run that hits a rate limit can be started again and picks
up where it stopped. The tool and grading tests (`tests/test_agent_tools.py`) need no API
key.

## Design decisions

**Publish changes, not snapshots.** The feed returns every station every few
seconds, and most stations have not changed. The producer remembers each
station's last published state and emits an event only when it changes. A
state then holds until the station's next event, which is exactly how the dbt
models read it.

**A data contract at both ends.** Events are built through a Pydantic model
(`src/bikeshare/contracts.py`) that rejects missing fields, negative counts,
unknown fields and naive timestamps. The sink validates every message again.
Anything that fails goes to a dead-letter topic with the error, never into the
table.

**At-least-once, deduplicated downstream.** The sink commits Kafka offsets only
after the Iceberg commit succeeds, so a crash replays a batch instead of losing
it. Each event has a deterministic id (a hash of the station, report time and
state), so replays are removed in `stg_station_status`. The fixture loader
deliberately writes duplicates to keep this path tested.

**Micro-batches sized for the table, not the stream.** Writing every message
would create thousands of tiny Parquet files. The sink flushes after 5,000
records or 120 seconds, whichever comes first (both configurable).

**Time-weighted metrics.** Averaging events would overweight busy minutes and
underweight quiet hours. `int_station_state_intervals` turns events into
intervals, and `fct_station_hourly` splits them at hour boundaries and weights
each state by the seconds it lasted. The last interval is closed at the
newest feed timestamp, never extended into the future.

**One catalog configuration.** The services, the fixture loader and dbt all
read the Iceberg catalog from pyiceberg's `PYICEBERG_CATALOG__DEFAULT__*`
variables. Moving from the local SQLite catalog and file warehouse to a REST
catalog on S3 is a configuration change.

## Run it

The fastest way is a GitHub Codespace (Docker and Python are preinstalled):
**Code → Codespaces → Create codespace**, then:

```bash
make run          # start Redpanda, then the producer, sink and reference services
make status       # check the three services
make logs         # follow their logs
make transform    # dbt build: models plus data tests
make dashboard    # Streamlit on port 8501
```

Without Kafka, `make fixture transform` loads deterministic synthetic data into
Iceberg and builds the models; this is what CI runs.

| Command | What it does |
|---|---|
| `make test` | Unit tests, plus an Iceberg round trip on a temporary catalog |
| `make lint` | Ruff lint and format check |
| `make ci` | Everything CI runs |
| `make stop` / `make down` | Stop the services / stop Redpanda |

### Long-running collection

The `collect` workflow (**Actions → collect → Run workflow**) runs the same
stack on a GitHub-hosted runner for up to about a day. A hosted job stops at six
hours, so the run is split into segments of up to 330 minutes that run back to
back and hand the Iceberg warehouse to each other as an artifact.
`scripts/collect.sh` restarts any service that exits during a segment and stops
the producer before the sink, so the last batch is written. A final job runs
`dbt build` on the result and writes a summary of the data to the run page; the
warehouse is kept as the `warehouse-final` artifact, and a later run can
continue it by passing that run's ID.

Each new segment starts a fresh producer, which republishes every station once;
those copies have the same `event_id` and are dropped in staging. During the
few minutes between segments a station is assumed to keep its last state.

## Compaction and snapshot expiry

The sink commits every two minutes, so the 25-hour run left `station_status` as
1,126 small files and 693 snapshots. `make compact` rewrites each closed day as
one file sorted by station and time, expires old snapshots, and deletes the
files nothing refers to any more. On that run's warehouse:

| | Before | After |
|---|---:|---:|
| Data files | 1,126 | 11 |
| Data size | 7.11 MiB | 1.29 MiB |
| Snapshots | 693 | 1 |
| Manifests and manifest lists | 1,386 | 12 |
| `metadata.json` files | 695 | 21 |
| Table folder on disk | 209 MB | 13 MB |
| Full scan with PyIceberg (best of 3) | 3.48 s | 0.04 s |
| Scan planning | 1.10 s | 0.02 s |

- **The rows are the same.** A hash over all 38,858 rows is identical before and
  after. The marts rebuilt from the compacted table match too: every count is
  equal, and the summed averages differ by at most 1e-11 because the rows are
  added in a different order.
- **Metadata was the bigger problem.** 7 MiB of data carried 199 MB of metadata.
  Every commit writes a new `metadata.json` that lists every snapshot so far, and
  PyIceberg keeps them all unless the table says otherwise. New tables are now
  created with `write.metadata.delete-after-commit.enabled`, and compaction sets
  it on older ones.
- **It is safe while the sink is writing.** A day's old files are removed and its
  new file added in one commit. If the sink committed to another day meanwhile,
  PyIceberg replays the commit on top of it; if it added a file to the same day,
  PyIceberg rejects the commit and the job reads the day again. `tests/test_compact.py`
  makes the sink commit in the middle of a compaction, in both ways, and checks
  that no row is lost.
- **Limits.** PyIceberg 0.12 has no compaction of its own, so the job reads a
  whole day into memory: fine for megabytes a day, not for gigabytes. Only days
  before the current UTC day are rewritten by default. Expiring a snapshot ends
  time travel to it. Superseded `metadata.json` files are removed on a local
  warehouse only. The timings are from one run on a small cloud machine.

## Data tests

`dbt build` runs schema tests (unique and not-null keys, relationships) and
four singular tests:

- one row per station and hour in `fct_station_hourly`;
- every state interval inside the time the feed was watched (a station that
  last reported days before collection started must not claim those days);
- at most 3,600 observed seconds per hour, and empty or full time never more
  than observed time;
- bikes plus docks never above station capacity (a warning: real feeds break
  this during capacity changes, so it is watched rather than enforced).

## Layout

```
src/bikeshare/      producer, sink, reference services; contract; Iceberg tables
transform/          dbt project (staging → intermediate → marts) and data tests
dashboard/          Streamlit app over the marts
scripts/            fixture loader (CI), collection runner and run summary
tests/              pytest suite
```

## Roadmap

- Orchestrate `dbt build` (Airflow or Dagster) and make the hourly fact incremental
- Join hourly weather to separate demand from rebalancing problems
- Predict which stations will run empty in the next hour

## Data

Station data comes from Bike Share Toronto's public GBFS feed. Check the
City of Toronto Open Data terms before redistributing any collected data.
