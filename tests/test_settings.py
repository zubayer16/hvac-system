import os
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest

from buildingpilot.settings import Settings


def test_from_env_uses_dataclass_defaults() -> None:
    @dataclass(frozen=True)
    class CustomSettings(Settings):
        database: Path = Path("custom.db")
        transport: Literal["kafka", "local"] = "local"
        bootstrap_servers: str = "broker:9093"
        topic: str = "custom.telemetry"
        fault_topic: str = "custom.faults"
        group_id: str = "custom-group"
        lateness_seconds: int = 42

    with patch.dict(os.environ, {}, clear=True):
        assert Settings.from_env() == Settings()
        assert CustomSettings.from_env() == CustomSettings()


def test_from_env_partial_override() -> None:
    with patch.dict(os.environ, {"BP_KAFKA_TOPIC": "custom.telemetry"}, clear=True):
        assert Settings.from_env() == Settings(topic="custom.telemetry")


def test_from_env_overrides() -> None:
    environment = {
        "BP_DATABASE": "custom.db",
        "BP_TRANSPORT": "local",
        "BP_KAFKA_BOOTSTRAP_SERVERS": "broker:9093",
        "BP_KAFKA_TOPIC": "custom.telemetry",
        "BP_KAFKA_FAULT_TOPIC": "custom.faults",
        "BP_KAFKA_GROUP_ID": "custom-group",
        "BP_ALLOWED_LATENESS_SECONDS": "0",
    }
    with patch.dict(os.environ, environment, clear=True):
        assert Settings.from_env() == Settings(
            database=Path("custom.db"),
            transport="local",
            bootstrap_servers="broker:9093",
            topic="custom.telemetry",
            fault_topic="custom.faults",
            group_id="custom-group",
            lateness_seconds=0,
        )


@pytest.mark.parametrize(
    "environment",
    [
        {"BP_TRANSPORT": "invalid"},
        {"BP_TRANSPORT": ""},
        {"BP_ALLOWED_LATENESS_SECONDS": "-1"},
        {"BP_ALLOWED_LATENESS_SECONDS": "invalid"},
        {"BP_ALLOWED_LATENESS_SECONDS": ""},
    ],
)
def test_from_env_rejects_invalid_values(environment: dict[str, str]) -> None:
    with patch.dict(os.environ, environment, clear=True), pytest.raises(ValueError):
        Settings.from_env()
