"""Runtime settings, read from environment variables.

The Iceberg catalog itself is configured through pyiceberg's own variables
(PYICEBERG_CATALOG__DEFAULT__URI, ...WAREHOUSE, ...), so the ingestion code and
dbt read exactly the same catalog configuration.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    gbfs_root: str
    kafka_bootstrap: str
    status_topic: str
    dlq_topic: str
    poll_seconds: float
    reference_seconds: float
    sink_batch_size: int
    sink_flush_seconds: float
    catalog_name: str
    namespace: str

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ.get
        return cls(
            gbfs_root=env(
                "GBFS_ROOT", "https://toronto.publicbikesystem.net/customer/gbfs/v2/en"
            ).rstrip("/"),
            kafka_bootstrap=env("KAFKA_BOOTSTRAP", "localhost:19092"),
            status_topic=env("STATUS_TOPIC", "station_status"),
            dlq_topic=env("DLQ_TOPIC", "station_status.dlq"),
            poll_seconds=float(env("POLL_SECONDS", "15")),
            reference_seconds=float(env("REFERENCE_SECONDS", "3600")),
            sink_batch_size=int(env("SINK_BATCH_SIZE", "5000")),
            sink_flush_seconds=float(env("SINK_FLUSH_SECONDS", "120")),
            catalog_name=env("ICEBERG_CATALOG", "default"),
            namespace=env("ICEBERG_NAMESPACE", "raw"),
        )
