"""MQTT connector for Mosquitto and other brokers."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import MqttConnection
from connectors.spark import DataFrameOutput, ViewSource, iter_batches, resolve_source, rows_result

if TYPE_CHECKING:
    from paho.mqtt.client import Client
    from pyspark.sql import DataFrame, SparkSession

_CONNECT_TIMEOUT = 10


class MqttReadInput(DataFrameOutput):
    """Collect messages for a limited time."""

    topic: str = Field(
        min_length=1, description="Topic filter. + matches one level and # all below it."
    )
    max_messages: int = Field(1000, ge=1, le=1_000_000, description="Stop after this many.")
    duration_seconds: float = Field(10, gt=0, le=3600, description="Stop after this long.")


class MqttWriteInput(ViewSource):
    """Publish a view."""

    topic: str = Field(pattern=r"^[^+#]+$", description="Topic to publish to.")
    retain: bool = Field(False, description="Keep the last message for future subscribers.")


@contextmanager
def _connect(on_ready: Callable[[Client], None] | None = None, **callbacks) -> Iterator[Client]:
    import paho.mqtt.client as mqtt

    settings = MqttConnection.from_env()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if settings.user:
        client.username_pw_set(settings.user, settings.secret())
    if settings.tls:
        client.tls_set()
    answered = threading.Event()
    failures: list[str] = []

    def on_connect(client, userdata, flags, reason, properties):
        if reason.is_failure:
            failures.append(str(reason))
        elif on_ready:
            on_ready(client)  # Runs again after a reconnect, which renews subscriptions.
        answered.set()

    client.on_connect = on_connect
    for name, callback in callbacks.items():
        setattr(client, name, callback)
    client.connect(settings.host, settings.port)
    client.loop_start()
    try:
        if not answered.wait(_CONNECT_TIMEOUT):
            raise TimeoutError("The MQTT broker did not answer")
        if failures:
            raise ConnectionError(f"The MQTT broker refused the connection: {failures[0]}")
        yield client
    finally:
        client.disconnect()
        client.loop_stop()


@connector_tool("mqtt_health_check")
def health_check() -> ConnectorResult:
    """Check that the MQTT broker is reachable and accepts the credentials."""
    with _connect():
        return success()


@connector_tool("mqtt_read", MqttReadInput)
def mqtt_read(
    params: MqttReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Collect MQTT messages for a limited time and load them into Spark.

    MQTT keeps no history: only messages published while this runs are received, plus
    retained ones. Returns the columns topic, payload (text) and received_at, which you can
    group into time windows with Spark.
    """
    rows: list[dict[str, Any]] = []
    done = threading.Event()

    def on_message(client, userdata, message):
        if len(rows) < params.max_messages:
            rows.append(
                {
                    "topic": message.topic,
                    "payload": message.payload.decode("utf-8", errors="replace"),
                    "received_at": datetime.now(UTC),
                }
            )
        if len(rows) >= params.max_messages:
            done.set()

    with _connect(lambda client: client.subscribe(params.topic, qos=1), on_message=on_message):
        done.wait(params.duration_seconds)
    return rows_result(rows, params, spark, limit_reached=done.is_set())


@connector_tool("mqtt_write", MqttWriteInput)
def mqtt_write(
    params: MqttWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Publish each row of a Spark temp view as a JSON message, and wait for delivery."""
    df = resolve_source(params.source_view, df)
    count = 0
    with _connect() as client:
        for rows in iter_batches(df, 500):
            sent = [
                client.publish(
                    params.topic, json.dumps(row, default=str), qos=1, retain=params.retain
                )
                for row in rows
            ]
            deadline = time.monotonic() + 30
            for message in sent:
                message.wait_for_publish(max(deadline - time.monotonic(), 0))
                if not message.is_published():
                    raise TimeoutError(f"Broker stopped confirming after {count} messages")
                count += 1
    return success(row_count=count, topic=params.topic)
