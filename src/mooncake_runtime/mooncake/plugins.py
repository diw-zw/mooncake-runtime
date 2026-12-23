"""Mooncake business callbacks used by the event executor."""

from __future__ import annotations

from mooncake_runtime.events.registry import register_callback
from mooncake_runtime.mooncake.drain import MooncakeStoreDrainer, status_name
from mooncake_runtime.mooncake.master_client import MooncakeMasterAdminClient


def register_mooncake_callbacks(
    master_client: MooncakeMasterAdminClient,
    drainer: MooncakeStoreDrainer | None = None,
    registry=None,
) -> None:
    """Register Mooncake callbacks, optionally in a local registry."""

    @register_callback("master_wait_ready", registry=registry)
    async def master_wait_ready() -> None:
        segments = await master_client.get_segments()
        if not segments:
            raise RuntimeError("Mooncake Master is reachable but reports no segments")

    @register_callback("segment_verify_ready", registry=registry)
    async def segment_verify_ready() -> None:
        if drainer is None:
            raise RuntimeError("segment_verify_ready requires a configured drainer")
        segments = await master_client.get_segments()
        own = [segment for segment in segments if drainer.is_source(segment)]
        if not own:
            raise RuntimeError(
                f"no segment is registered for store address {drainer.source_address!r}"
            )
        unhealthy = [segment["segment_name"] for segment in own if status_name(segment) != "OK"]
        if unhealthy:
            raise RuntimeError("store segments are not OK: " + ",".join(unhealthy))

    @register_callback("store_drain", registry=registry)
    async def store_drain() -> None:
        if drainer is None:
            raise RuntimeError("store_drain requires a configured drainer")
        await drainer.drain()

