from __future__ import annotations

import pytest

from mooncake_runtime.events.executor import EventExecutor, MemorySignalSource
from mooncake_runtime.events.registry import register_callback
from mooncake_runtime.mooncake.drain import MooncakeStoreDrainer
from mooncake_runtime.mooncake.plugins import register_mooncake_callbacks

from tests.test_mooncake_drain import FakeMasterClient, segment


async def test_store_drain_callback_clears_rbg_signal():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458"), segment("10.0.0.5:13204")],
        final_segments=[
            segment("10.0.0.2:13458", status="DRAINED", used=0, capacity=0),
            segment("10.0.0.5:13204"),
        ],
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0, timeout=1)
    registry = {}
    register_mooncake_callbacks(client, drainer, registry)

    signal = "mooncake.runtime/store=drain"
    source = MemorySignalSource({signal})
    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((signal, registry["store_drain"]),),
        signal_source=source,
    )

    assert await executor.run_once() == 1
    assert client.created_jobs
    assert await source.signals() == set()


async def test_master_wait_ready_requires_segments():
    client = FakeMasterClient(segments=[])
    registry = {}
    register_mooncake_callbacks(client, None, registry)

    with pytest.raises(RuntimeError, match="reports no segments"):
        await registry["master_wait_ready"]()


async def test_segment_verify_ready_rejects_unhealthy_segment():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458", status="DRAINED", used=0, capacity=0)]
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2")
    registry = {}
    register_mooncake_callbacks(client, drainer, registry)

    with pytest.raises(RuntimeError, match="not OK"):
        await registry["segment_verify_ready"]()


async def test_segment_verify_ready_accepts_healthy_segment():
    client = FakeMasterClient(segments=[segment("10.0.0.2:13458")])
    drainer = MooncakeStoreDrainer(client, "10.0.0.2")
    registry = {}
    register_mooncake_callbacks(client, drainer, registry)

    await registry["segment_verify_ready"]()


def test_callback_registration_rejects_duplicate_names():
    registry = {}

    async def callback() -> None:
        return None

    register_callback("one", registry=registry)(callback)
    with pytest.raises(ValueError, match="already registered"):
        register_callback("one", registry=registry)(callback)

