"""Unit tests for configuration parsing, URI validation, and credential redaction."""

from __future__ import annotations

import pytest

from pymongomulti.config import ClusterConfig, MultiClientOptions, parse_clusters, redact_uri
from pymongomulti.errors import ConfigurationError


def test_redact_uri_hides_credentials() -> None:
    uri = "mongodb+srv://alice:s3cr3t@cluster1.example.net/mydb?retryWrites=true"
    redacted = redact_uri(uri)
    assert "alice" not in redacted
    assert "s3cr3t" not in redacted
    assert "***:***@" in redacted
    assert "cluster1.example.net/mydb" in redacted


def test_parse_clusters_from_list() -> None:
    configs = parse_clusters(
        [
            "mongodb://localhost:27017/",
            "mongodb://localhost:27018/",
            "mongodb://localhost:27019/",
        ]
    )
    assert [c.name for c in configs] == ["cluster_1", "cluster_2", "cluster_3"]


def test_parse_clusters_from_dict_with_options() -> None:
    configs = parse_clusters(
        {
            "us_east": "mongodb://localhost:27017/",
            "eu_west": {"uri": "mongodb://localhost:27018/", "maxPoolSize": 50},
        }
    )
    assert configs[0].name == "us_east"
    assert configs[1].name == "eu_west"
    assert configs[1].options == {"maxPoolSize": 50}


def test_parse_clusters_rejects_empty_and_duplicates() -> None:
    with pytest.raises(ConfigurationError):
        parse_clusters([])

    with pytest.raises(ConfigurationError):
        parse_clusters("mongodb://localhost:27017/")  # type: ignore[arg-type]

    with pytest.raises(ConfigurationError, match="Duplicate cluster configuration"):
        parse_clusters(
            [
                "mongodb://localhost:27017/app",
                "mongodb://localhost:27017/app",
            ]
        )

    with pytest.raises(ConfigurationError, match="Duplicate cluster name"):
        parse_clusters(
            [
                ClusterConfig(name="c1", uri="mongodb://localhost:27017/"),
                ClusterConfig(name="c1", uri="mongodb://localhost:27018/"),
            ]
        )


def test_invalid_uri_redacts_credentials_in_error() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ClusterConfig(name="bad", uri="mongodb://secretuser:secretpass@")
    msg = str(exc_info.value)
    assert "secretuser" not in msg
    assert "secretpass" not in msg


def test_multi_client_options_validation() -> None:
    with pytest.raises(ConfigurationError):
        MultiClientOptions(failure_policy="ignore")  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        MultiClientOptions(max_workers=0)
    with pytest.raises(ConfigurationError):
        MultiClientOptions(operation_timeout=0)

