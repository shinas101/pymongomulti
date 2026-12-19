"""Configuration parsing, URI validation, and credential redaction for PyMongoMulti."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from pymongo import uri_parser
from pymongo.errors import ConfigurationError as PyMongoConfigurationError
from pymongo.errors import InvalidURI

from pymongomulti.errors import ConfigurationError

FailurePolicy = Literal["strict", "partial"]

_URI_CREDS_RE = re.compile(r"(mongodb(?:\+srv)?://)([^/@\s]+)@")

WRAPPER_OPTION_KEYS: frozenset[str] = frozenset(
    {
        "read_strategy",
        "write_strategy",
        "failure_policy",
        "max_workers",
        "track_source",
        "primary_cluster",
        "hash_key",
        "operation_timeout",
        "failover_on_full",
        "full_cluster_cooldown",
        "deduplicate",
        "coordinator_uri",
        "coordinator_database",
        "global_unique",
        "auto_rebalance",
        "replication_factor",
        "num_partitions",
        "allow_unacknowledged",
    }
)


def redact_uri(uri: str) -> str:
    """Return a copy of a MongoDB URI with userinfo credentials redacted."""
    return _URI_CREDS_RE.sub(r"\1***:***@", uri)


def redact_text(text: str) -> str:
    """Redact any MongoDB URI credentials embedded in arbitrary text."""
    return _URI_CREDS_RE.sub(r"\1***:***@", text)


@dataclass(frozen=True, slots=True)
class ClusterConfig:
    """Validated configuration for a single MongoDB cluster."""

    name: str
    uri: str
    options: dict[str, Any] = field(default_factory=dict)
    redacted_uri: str = field(init=False)
    nodelist: tuple[tuple[str, int | None], ...] = field(init=False)
    default_database: str | None = field(init=False)

    def __post_init__(self) -> None:
        if not self.name or not isinstance(self.name, str):
            raise ConfigurationError("Cluster name must be a non-empty string.")
        if not self.uri or not isinstance(self.uri, str):
            raise ConfigurationError(f"URI for cluster {self.name!r} must be a non-empty string.")

        redacted = redact_uri(self.uri)
        object.__setattr__(self, "redacted_uri", redacted)

        try:
            parsed = uri_parser.parse_uri(self.uri, validate=True)
        except (InvalidURI, PyMongoConfigurationError, ValueError) as exc:
            raise ConfigurationError(
                f"Invalid MongoDB URI for cluster {self.name!r} ({redacted}): {redact_text(str(exc))}"
            ) from exc

        nodelist = tuple(sorted((host, port) for host, port in parsed.get("nodelist", [])))
        object.__setattr__(self, "nodelist", nodelist)
        object.__setattr__(self, "default_database", parsed.get("database"))
        object.__setattr__(self, "options", dict(self.options))

    def __repr__(self) -> str:
        return f"ClusterConfig(name={self.name!r}, uri={self.redacted_uri!r})"


@dataclass(frozen=True, slots=True)
class MultiClientOptions:
    """Wrapper-specific options separated from native PyMongo client options."""

    read_strategy: Any = "parallel"
    write_strategy: Any = "round_robin"
    failure_policy: FailurePolicy = "strict"
    max_workers: int | None = None
    track_source: bool = True
    primary_cluster: str | None = None
    hash_key: str | Sequence[str] | Callable[[Mapping[str, Any]], Any] | None = "_id"
    operation_timeout: float | None = None
    failover_on_full: bool = True
    full_cluster_cooldown: float = 60.0
    deduplicate: bool = False
    coordinator_uri: str | None = None
    coordinator_database: str = "_pymongomulti"
    global_unique: bool = False
    auto_rebalance: bool = False
    replication_factor: int = 1
    num_partitions: int = 4096
    allow_unacknowledged: bool = False

    def __post_init__(self) -> None:
        if self.failure_policy not in ("strict", "partial"):
            raise ConfigurationError(
                f"Invalid failure_policy {self.failure_policy!r}; expected 'strict' or 'partial'."
            )
        if self.max_workers is not None and self.max_workers < 1:
            raise ConfigurationError("max_workers must be >= 1 when specified.")
        if self.operation_timeout is not None and self.operation_timeout <= 0:
            raise ConfigurationError("operation_timeout must be > 0 when specified.")
        if self.full_cluster_cooldown < 0:
            raise ConfigurationError("full_cluster_cooldown must be >= 0.")
        if self.replication_factor < 1:
            raise ConfigurationError("replication_factor must be >= 1.")
        if self.num_partitions < 1:
            raise ConfigurationError("num_partitions must be >= 1.")
        if (self.global_unique or self.auto_rebalance or self.replication_factor > 1) and not self.coordinator_uri:
            raise ConfigurationError(
                "coordinator_uri is required when global_unique, auto_rebalance, or replication_factor > 1 is enabled."
            )


ClusterInput = (
    Sequence[str | ClusterConfig]
    | Mapping[str, str | Mapping[str, Any]]
)


def parse_clusters(clusters: ClusterInput) -> tuple[ClusterConfig, ...]:
    """Normalize sequence or mapping cluster definitions into validated ClusterConfigs.

    Detects empty cluster lists, invalid URIs, duplicate cluster names, and duplicate
    cluster endpoints.
    """
    if isinstance(clusters, (str, bytes)):
        raise ConfigurationError(
            "clusters must be a sequence of URIs or a mapping of cluster names to URIs, not a string."
        )

    configs: list[ClusterConfig] = []
    if isinstance(clusters, Mapping):
        for name, spec in clusters.items():
            if isinstance(spec, str):
                configs.append(ClusterConfig(name=name, uri=spec))
            elif isinstance(spec, Mapping):
                spec_copy = dict(spec)
                uri = spec_copy.pop("uri", None)
                if not isinstance(uri, str) or not uri:
                    raise ConfigurationError(
                        f"Cluster {name!r} mapping must contain a non-empty 'uri' string."
                    )
                for key in WRAPPER_OPTION_KEYS:
                    if key in spec_copy:
                        raise ConfigurationError(
                            f"Wrapper option {key!r} cannot be set per-cluster on {name!r}."
                        )
                configs.append(ClusterConfig(name=name, uri=uri, options=spec_copy))
            else:
                raise ConfigurationError(
                    f"Invalid specification for cluster {name!r}: expected URI string or options mapping."
                )
    elif isinstance(clusters, Sequence):
        for idx, item in enumerate(clusters, start=1):
            if isinstance(item, ClusterConfig):
                configs.append(item)
            elif isinstance(item, str):
                configs.append(ClusterConfig(name=f"cluster_{idx}", uri=item))
            else:
                raise ConfigurationError(
                    f"Invalid cluster entry at index {idx - 1}: expected URI string or ClusterConfig."
                )
    else:
        raise ConfigurationError(
            "clusters must be a sequence of URIs or a mapping of cluster names to URIs."
        )

    if not configs:
        raise ConfigurationError("At least one MongoDB cluster must be configured.")

    seen_names: set[str] = set()
    seen_targets: dict[tuple[tuple[tuple[str, int | None], ...], str | None], str] = {}
    for cfg in configs:
        if cfg.name in seen_names:
            raise ConfigurationError(f"Duplicate cluster name detected: {cfg.name!r}.")
        seen_names.add(cfg.name)

        target_key = (cfg.nodelist, cfg.default_database)
        if target_key in seen_targets:
            other = seen_targets[target_key]
            raise ConfigurationError(
                f"Duplicate cluster configuration detected: {cfg.name!r} ({cfg.redacted_uri}) "
                f"targets the same endpoint as {other!r}."
            )
        seen_targets[target_key] = cfg.name

    return tuple(configs)
