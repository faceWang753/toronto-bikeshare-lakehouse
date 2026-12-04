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

## Data tests

`dbt build` runs schema tests (unique and not-null keys, relationships) and
three singular tests:

- one row per station and hour in `fct_station_hourly`;
- at most 3,600 observed seconds per hour, and empty or full time never more
  than observed time;
- bikes plus docks never above station capacity (a warning: real feeds break
  this during capacity changes, so it is watched rather than enforced).

## Layout

```
src/bikeshare/      producer, sink, reference services; contract; Iceberg tables
transform/          dbt project (staging → intermediate → marts) and data tests
dashboard/          Streamlit app over the marts
scripts/            fixture loader used by CI
tests/              pytest suite
```

## Roadmap

- Compaction of small Iceberg files and snapshot expiry
- Orchestrate `dbt build` (Airflow or Dagster) and make the hourly fact incremental
- Join hourly weather to separate demand from rebalancing problems
- Predict which stations will run empty in the next hour

## Data

Station data comes from Bike Share Toronto's public GBFS feed. Check the
City of Toronto Open Data terms before redistributing any collected data.
