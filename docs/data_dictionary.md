# Data dictionary and metric definitions

This file is written for people and for the question-answering agent, which
retrieves passages from it.

## What one row means

### dim_station

One row per station, from the newest `station_information` snapshot: name,
latitude, longitude and `capacity` (the number of docks). `first_seen_at` is
when the pipeline first saw the station, not when the station opened.

### fct_station_hourly

One row per station and clock hour (UTC). `observed_seconds` is how much of
that hour the station's state was known, at most 3,600. `empty_seconds` and
`full_seconds` are the parts of the hour the station spent empty or full.
`avg_bikes_available`, `avg_ebikes_available` and `avg_docks_available` are
time-weighted averages over the observed part of the hour.

### mart_station_reliability

One row per station over the last 7 days of observations. `pct_time_empty` and
`pct_time_full` are fractions between 0 and 1: seconds empty (or full) divided
by seconds observed. `observed_hours` is the denominator in hours.
`availability_changes` is how many times the station's bike or dock count
changed in that period.

### mart_system_hourly

One row per clock hour for the whole system. `stations_mostly_empty` counts
stations that were empty for more than half of the time they were observed in
that hour; `stations_mostly_full` is the same for full.

## Definitions

### Empty and full

A station is empty when `num_bikes_available` is 0: a rider who walks up cannot
rent a bike. A station is full when `num_docks_available` is 0: a rider who
arrives cannot return one. A station can be neither, and a station with no
working docks can be both.

### Time-weighted

The feed is turned into state-change events, so a busy station produces many
events and a quiet one few. Averaging events would overweight busy minutes.
Every metric instead weights each state by the number of seconds it lasted.

### Observed time

A station's state is known from its first event in the collection window until
the newest feed timestamp. Time before the window is not counted, even if the
station last reported days earlier. During the few minutes between two
collection segments a station is assumed to keep its last state.

### Silent stations

The feed keeps listing stations that have stopped reporting, with the counts
from their last report, which can be months old. A station whose newest report
is more than 24 hours older than the start of collection is treated as silent:
it stays in `dim_station`, but it has no rows in `fct_station_hourly`,
`mart_station_reliability` or `mart_system_hourly`, because its state during
the window is not known.

### Stations empty the whole time

Some stations show no bikes for the entire period. A station whose bike and
dock counts also never changed (`availability_changes` is 0) had no rental and
no return while it was watched, so it is more likely out of service for the
season than in demand; the feed cannot tell the two apart. "Which station was
empty most often" therefore has no single answer: report how many stations
were empty the whole time, then rank the rest.

## What the data does not tell you

- It does not show trips or riders. A station that is empty all day may be in
  high demand, out of service for the winter, or simply not restocked; the feed
  cannot tell these apart.
- It does not show bikes in transit or in repair.
- Timestamps are UTC. Toronto is UTC-5 in winter and UTC-4 in summer.
- The published run covers about one winter day, so it says nothing about a
  typical week or about summer.
