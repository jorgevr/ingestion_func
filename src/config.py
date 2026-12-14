"""Externalized configuration loader for PVDAQ ingestion functions.

Reads all settings from os.environ, parses typed values, and raises
ConfigurationError on missing required settings.

Provides load_historical_config() for feature 002 (historical PVDAQ CSV
ingestion). Feature 001's daily-polling Config/load_config() was retired in
R2.9 along with the pvdaq_ingestion function.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field


class ConfigurationError(Exception):
    """Raised when a required configuration setting is missing or invalid."""


@dataclass(frozen=True)
class HistoricalConfig:
    """Typed configuration for the PVDAQ historical ingestion function (feature 002)."""

    # OEDI Data Lake settings
    oedi_bucket_url: str
    oedi_historical_prefix: str

    # Historical site selection
    pvdaq_historical_site_ids: list[int]
    pvdaq_historical_cron_schedule: str

    # Service Bus
    pvdaq_historical_queue_name: str
    service_bus_queue_name: str
    dead_letter_queue_name: str
    service_bus_fully_qualified_namespace: str

    # File tracking
    file_tracking_table_name: str
    table_storage_uri: str

    # Data storage (Blob API, ADR 0005) — shared names, docs/contracts.md
    # "Shared configuration": at least one of DATA_STORAGE_CONNECTION /
    # DATA_STORAGE_ACCOUNT_URL must be set; data_storage_account_url is ""
    # when only the connection string is configured (local/emulator mode).
    data_storage_account_url: str
    bronze_container: str

    # Metadata
    tenant_id: str
    mapping_version_pvdaq: str
    schema_version_pvdaq: str

    # Per-site overrides (optional). ``pvdaq_historical_site_folders`` maps a
    # site ID to its OEDI folder name when it is not the default
    # ``{site_id}_OEDI`` (e.g. ``7333`` -> ``7333_5_min_OEDI``).
    # ``pvdaq_historical_exclude_files`` maps a site ID to filename substrings
    # whose CSVs are skipped at discovery time.
    pvdaq_historical_site_folders: dict[int, str] = field(default_factory=dict)
    pvdaq_historical_exclude_files: dict[int, tuple[str, ...]] = field(
        default_factory=dict
    )

    # A file whose latest status is queued/processing is "in flight" and is not
    # re-enqueued by the dispatcher until its last update is older than this
    # many minutes (PVDAQ_HISTORICAL_STALE_AFTER_MINUTES).
    pvdaq_historical_stale_after_minutes: int = 60


# Required only when ServiceBusConnection (connection string) is not set
_REQUIRED_WHEN_NO_CONN_STR: list[str] = [
    "ServiceBusConnection__fullyQualifiedNamespace",
]

# Required only when DATA_STORAGE_CONNECTION (connection string) is not set —
# i.e. at least one of the two must be present, or storage clients have no way
# to build a BlobServiceClient (docs/contracts.md "Shared configuration").
_REQUIRED_WHEN_NO_DATA_STORAGE_CONN_STR: list[str] = [
    "DATA_STORAGE_ACCOUNT_URL",
]


def _parse_site_entries(raw: str) -> tuple[list[int], dict[int, str]]:
    """Parse ``PVDAQ_HISTORICAL_SITE_IDS`` into site IDs and folder overrides.

    Each comma-separated entry is ``<site_id>`` (folder ``{site_id}_OEDI``) or
    ``<site_id>:<variant>`` (folder ``{site_id}_{variant}_OEDI``, e.g.
    ``7333:5_min`` -> ``7333_5_min_OEDI``). The site ID stays a plain integer so
    work items and events keep their existing shape. A site ID may appear only
    once.
    """
    site_ids: list[int] = []
    folders: dict[int, str] = {}
    for entry in (e.strip() for e in raw.split(",")):
        if not entry:
            continue
        id_part, _, variant = entry.partition(":")
        variant = variant.strip()
        try:
            site_id = int(id_part.strip())
        except ValueError as exc:
            raise ConfigurationError(
                "PVDAQ_HISTORICAL_SITE_IDS must be a comma-separated list of "
                f"integers (optionally '<id>:<variant>'), got: {raw!r}"
            ) from exc
        if ":" in entry and not re.fullmatch(r"[A-Za-z0-9_]+", variant):
            raise ConfigurationError(
                f"PVDAQ_HISTORICAL_SITE_IDS entry {entry!r} has an invalid variant "
                "(letters, digits and underscores only)"
            )
        if site_id in site_ids:
            raise ConfigurationError(
                f"PVDAQ_HISTORICAL_SITE_IDS lists site {site_id} more than once"
            )
        site_ids.append(site_id)
        if variant:
            folders[site_id] = f"{site_id}_{variant}_OEDI"
    return site_ids, folders


def _parse_site_ids(raw: str) -> list[int]:
    """Parse a comma-separated string of site IDs into a list of integers."""
    return _parse_site_entries(raw)[0]


def _parse_exclude_files(raw: str) -> dict[int, tuple[str, ...]]:
    """Parse ``PVDAQ_HISTORICAL_EXCLUDE_FILES`` (``<site_id>:<substring>,...``).

    A CSV of the given site whose file name contains the substring is skipped
    when files are discovered. Repeated site IDs accumulate substrings.
    """
    excludes: dict[int, list[str]] = {}
    for entry in (e.strip() for e in raw.split(",")):
        if not entry:
            continue
        id_part, sep, pattern = entry.partition(":")
        try:
            site_id = int(id_part.strip())
        except ValueError:
            site_id = 0
        if not sep or site_id < 1 or not pattern:
            raise ConfigurationError(
                "PVDAQ_HISTORICAL_EXCLUDE_FILES must be a comma-separated list of "
                f"'<site_id>:<substring>' entries, got: {raw!r}"
            )
        excludes.setdefault(site_id, []).append(pattern)
    return {site_id: tuple(patterns) for site_id, patterns in excludes.items()}


def _require(name: str) -> str:
    """Return the value of an environment variable or raise ConfigurationError."""
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        raise ConfigurationError(f"Missing required configuration setting: {name}")
    return value.strip()


# Mirrors contracts/dataset-available.v1.json's mapping_version pattern
# (schemas/contracts/dataset-available.v1.json, vendored — R2.3). "unknown"
# is the explicit sentinel for "no field mapping at dataset level"; any
# other value must be "v<N>". Checked once at startup rather than left to
# fail validation per-message inside build_dataset_envelope, naming this
# variable specifically so a bad value is diagnosable from the host-start
# failure alone (R2.3b F3).
_MAPPING_VERSION_PATTERN = re.compile(r"^(v[0-9]+|unknown)$")


def _validate_mapping_version(value: str) -> str:
    """Validate MAPPING_VERSION_PVDAQ, raising ConfigurationError (naming
    the variable) if it doesn't match ``^(v[0-9]+|unknown)$``."""
    if not _MAPPING_VERSION_PATTERN.match(value):
        raise ConfigurationError(
            f"MAPPING_VERSION_PVDAQ must match ^(v[0-9]+|unknown)$, got: {value!r}"
        )
    return value


def _parse_stale_after_minutes(raw: str | None) -> int:
    """Parse ``PVDAQ_HISTORICAL_STALE_AFTER_MINUTES``: integer >= 1, default 60."""
    if raw is None or raw.strip() == "":
        return 60
    try:
        value = int(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(
            f"PVDAQ_HISTORICAL_STALE_AFTER_MINUTES must be an integer >= 1, got: {raw!r}"
        ) from exc
    if value < 1:
        raise ConfigurationError(
            f"PVDAQ_HISTORICAL_STALE_AFTER_MINUTES must be an integer >= 1, got: {raw!r}"
        )
    return value


_HISTORICAL_REQUIRED_SETTINGS: list[str] = [
    "PVDAQ_HISTORICAL_SITE_IDS",
    "PVDAQ_HISTORICAL_CRON_SCHEDULE",
    "PVDAQ_HISTORICAL_QUEUE_NAME",
    "SERVICE_BUS_QUEUE_NAME",
    "DEAD_LETTER_QUEUE_NAME",
    "FILE_TRACKING_TABLE_NAME",
    "TableStorageConnection__tableServiceUri",
    "BRONZE_CONTAINER",
]


def load_historical_config() -> HistoricalConfig:
    """Load and validate configuration for the historical ingestion function.

    Returns:
        A fully populated HistoricalConfig instance.

    Raises:
        ConfigurationError: If any required setting is missing or invalid.
    """
    missing = [
        name
        for name in _HISTORICAL_REQUIRED_SETTINGS
        if not os.environ.get(name, "").strip()
    ]
    if not os.environ.get("ServiceBusConnection", "").strip():
        missing += [
            n for n in _REQUIRED_WHEN_NO_CONN_STR if not os.environ.get(n, "").strip()
        ]
    if not os.environ.get("DATA_STORAGE_CONNECTION", "").strip():
        missing += [
            n
            for n in _REQUIRED_WHEN_NO_DATA_STORAGE_CONN_STR
            if not os.environ.get(n, "").strip()
        ]
    if missing:
        raise ConfigurationError(
            f"Missing required configuration setting(s): {', '.join(missing)}"
        )

    raw_site_ids = _require("PVDAQ_HISTORICAL_SITE_IDS")
    site_ids, site_folders = _parse_site_entries(raw_site_ids)
    exclude_files = _parse_exclude_files(
        os.environ.get("PVDAQ_HISTORICAL_EXCLUDE_FILES", "")
    )

    return HistoricalConfig(
        oedi_bucket_url=os.environ.get(
            "OEDI_BUCKET_URL", "https://oedi-data-lake.s3.amazonaws.com"
        ).strip(),
        oedi_historical_prefix=os.environ.get(
            "OEDI_HISTORICAL_PREFIX", "pvdaq/2023-solar-data-prize"
        ).strip(),
        pvdaq_historical_site_ids=site_ids,
        pvdaq_historical_cron_schedule=_require("PVDAQ_HISTORICAL_CRON_SCHEDULE"),
        pvdaq_historical_queue_name=_require("PVDAQ_HISTORICAL_QUEUE_NAME"),
        service_bus_queue_name=_require("SERVICE_BUS_QUEUE_NAME"),
        dead_letter_queue_name=_require("DEAD_LETTER_QUEUE_NAME"),
        # Not _require(): the "missing" check above already guarantees at
        # least one of ServiceBusConnection / …__fullyQualifiedNamespace is
        # set; when the former (a connection string) covers it, this may
        # legitimately be blank — _make_emitter re-checks ServiceBusConnection
        # directly and never reads this field in that branch.
        service_bus_fully_qualified_namespace=os.environ.get(
            "ServiceBusConnection__fullyQualifiedNamespace", ""
        ).strip(),
        file_tracking_table_name=_require("FILE_TRACKING_TABLE_NAME"),
        table_storage_uri=_require("TableStorageConnection__tableServiceUri"),
        # Not _require(): the "missing" check above already guarantees at
        # least one of DATA_STORAGE_CONNECTION / DATA_STORAGE_ACCOUNT_URL is
        # set: when the former covers it, this may legitimately be blank.
        data_storage_account_url=os.environ.get("DATA_STORAGE_ACCOUNT_URL", "").strip(),
        bronze_container=_require("BRONZE_CONTAINER"),
        tenant_id=os.environ.get("TENANT_ID", "default").strip(),
        mapping_version_pvdaq=_validate_mapping_version(
            os.environ.get("MAPPING_VERSION_PVDAQ", "unknown").strip()
        ),
        schema_version_pvdaq=os.environ.get("SCHEMA_VERSION_PVDAQ", "v1").strip(),
        pvdaq_historical_site_folders=site_folders,
        pvdaq_historical_exclude_files=exclude_files,
        pvdaq_historical_stale_after_minutes=_parse_stale_after_minutes(
            os.environ.get("PVDAQ_HISTORICAL_STALE_AFTER_MINUTES")
        ),
    )
