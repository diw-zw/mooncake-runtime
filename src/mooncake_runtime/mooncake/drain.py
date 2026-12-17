"""Drain one Mooncake store before it is updated or removed."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Mapping

from mooncake_runtime.logger import init_logger
from mooncake_runtime.mooncake.master_client import MooncakeMasterAdminClient


@dataclass(frozen=True)
class DrainResult:
    """Outcome of one store drain operation."""

    job_id: str | None
    source_segments: tuple[str, ...]
    target_segments: tuple[str, ...]
    migrated_bytes: int = 0
    already_drained: bool = False


def status_name(segment: Mapping[str, Any]) -> str:
    """Read a segment's status name, tolerating API field variations."""

    value = segment.get("status_name", segment.get("status"))
    if value is None:
        return ""
    return str(value).strip().upper()


class MooncakeStoreDrainer:
    """Move all data owned by one store to the remaining healthy stores."""

    def __init__(
        self,
        client: MooncakeMasterAdminClient,
        source_address: str,
        poll_interval: float = 3.0,
        timeout: float = 600.0,
        max_concurrency: int = 4,
        logger=None,
    ):
        if not source_address:
            raise ValueError("source store address is required")
        self.client = client
        self.source_address = source_address
        self.poll_interval = max(0.1, float(poll_interval))
        self.timeout = float(timeout)
        self.max_concurrency = int(max_concurrency)
        self.logger = logger or init_logger(__name__)

    def is_source(self, segment: Mapping[str, Any]) -> bool:
        """Whether one segment detail belongs to this store."""

        return segment["segment_name"].startswith(f"{self.source_address}:")

    def _is_target(self, segment: Mapping[str, Any]) -> bool:
        if self.is_source(segment):
            return False
        if status_name(segment) != "OK":
            return False
        capacity = segment.get("allocator_capacity_bytes") or 0
        return int(capacity) > 0

    async def drain(self) -> DrainResult:
        """Drain this store and verify that its segments report DRAINED.

        The operation is idempotent: a store whose segments already report
        DRAINED is not drained again, so an RBG retry after a lost label-clear
        response is safe.
        """

        segments = await self.client.get_segments()
        source_segments = tuple(
            segment["segment_name"] for segment in segments if self.is_source(segment)
        )
        if not source_segments:
            raise RuntimeError(
                f"no Mooncake segment is registered for source address {self.source_address!r}"
            )

        source_statuses = {
            segment["segment_name"]: status_name(segment)
            for segment in segments
            if self.is_source(segment)
        }
        if all(status == "DRAINED" for status in source_statuses.values()):
            self.logger.info(
                "store already drained: address=%s segments=%s",
                self.source_address,
                ",".join(source_segments),
            )
            return DrainResult(
                job_id=None,
                source_segments=source_segments,
                target_segments=(),
                already_drained=True,
            )

        target_segments = tuple(
            segment["segment_name"] for segment in segments if self._is_target(segment)
        )
        if not target_segments:
            raise RuntimeError(
                "no healthy target segment is available; refusing to drain "
                f"{','.join(source_segments)}"
            )

        self.logger.info(
            "creating drain job: sources=%s targets=%s max_concurrency=%d",
            ",".join(source_segments),
            ",".join(target_segments),
            self.max_concurrency,
        )
        job_id = await self.client.create_drain_job(
            source_segments, target_segments, self.max_concurrency
        )

        deadline = time.monotonic() + self.timeout
        final_status: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            await asyncio.sleep(self.poll_interval)
            final_status = await self.client.query_drain_job(job_id)
            job_status = str(
                final_status.get("status_name")
                or final_status.get("status")
                or final_status.get("state")
                or ""
            ).upper()
            self.logger.debug(
                "drain job status: job_id=%s status=%s",
                job_id,
                job_status,
            )
            if job_status == "SUCCEEDED":
                break
            if job_status in {"FAILED", "CANCELED"}:
                raise RuntimeError(f"drain job {job_id} ended in {job_status}: {final_status}")
        else:
            raise TimeoutError(
                f"drain job {job_id} did not finish within {self.timeout:.0f}s"
            )

        segments = await self.client.get_segments()
        not_drained = [
            segment["segment_name"]
            for segment in segments
            if self.is_source(segment) and status_name(segment) != "DRAINED"
        ]
        if not_drained:
            raise RuntimeError(
                "drain job succeeded but source segments are not DRAINED: "
                + ",".join(not_drained)
            )

        migrated_bytes = 0
        if final_status is not None:
            raw_bytes = final_status.get("migrated_bytes")
            if isinstance(raw_bytes, int):
                migrated_bytes = raw_bytes

        self.logger.info(
            "drain completed: job_id=%s sources=%s targets=%s migrated_bytes=%d",
            job_id,
            ",".join(source_segments),
            ",".join(target_segments),
            migrated_bytes,
        )
        return DrainResult(
            job_id=job_id,
            source_segments=source_segments,
            target_segments=target_segments,
            migrated_bytes=migrated_bytes,
        )

