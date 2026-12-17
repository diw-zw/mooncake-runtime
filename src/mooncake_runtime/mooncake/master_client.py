"""Async client for the Mooncake Master metrics/admin HTTP API."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import aiohttp


class MooncakeAdminAPIError(RuntimeError):
    """Raised when the Master admin API returns an unexpected payload."""


class MooncakeMasterAdminClient:
    """Call the Master admin HTTP endpoints used by lifecycle callbacks.

    The API is defined by Mooncake Transfer Engine v0.3.14. The client stays
    deliberately small: segment discovery, drain-job creation, and job status
    polling are the only operations needed by upgrade and scale-down draining.
    """

    def __init__(self, base_url: str, timeout: float = 15.0):
        normalized = (base_url or "").rstrip("/")
        if not normalized.startswith(("http://", "https://")):
            raise ValueError(
                "MOONCAKE_MASTER_ADMIN_URL must start with http:// or https://: "
                f"{base_url!r}"
            )
        self.base_url = normalized
        self.timeout = aiohttp.ClientTimeout(total=float(timeout))

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        async with aiohttp.ClientSession() as session:
            async with session.request(
                method,
                url,
                json=json_body,
                params=params,
                timeout=self.timeout,
            ) as response:
                response.raise_for_status()
                if response.content_type == "application/json":
                    return await response.json()
                text = await response.text()
                raise MooncakeAdminAPIError(
                    f"unexpected content type from {url}: {response.content_type}; body={text!r}"
                )

    async def get_segments(self) -> list[dict[str, Any]]:
        """Return every Master-registered segment detail object."""

        payload = await self._request("GET", "/get_segments_detail")
        if not isinstance(payload, dict):
            raise MooncakeAdminAPIError("get_segments_detail response must be an object")
        segments = payload.get("segments")
        if not isinstance(segments, list):
            raise MooncakeAdminAPIError("get_segments_detail response has no segments list")
        for segment in segments:
            if not isinstance(segment, dict) or not isinstance(segment.get("segment_name"), str):
                raise MooncakeAdminAPIError("segment detail entries need a string segment_name")
        return segments

    async def get_segment_status(self, segment: str) -> dict[str, Any]:
        """Return detailed status for one segment."""

        payload = await self._request(
            "GET", "/api/v1/segments/status", params={"segment": segment}
        )
        if not isinstance(payload, dict):
            raise MooncakeAdminAPIError("segment status response must be an object")
        return payload

    async def create_drain_job(
        self,
        segments: Sequence[str],
        target_segments: Sequence[str],
        max_concurrency: int = 4,
    ) -> str:
        """Create a drain job and return its job id."""

        if not segments:
            raise ValueError("drain job needs at least one source segment")
        if not target_segments:
            raise ValueError("drain job needs at least one target segment")

        payload = await self._request(
            "POST",
            "/api/v1/drain_jobs",
            json_body={
                "segments": list(segments),
                "target_segments": list(target_segments),
                "max_concurrency": max(1, int(max_concurrency)),
            },
        )
        if not isinstance(payload, dict) or not isinstance(payload.get("job_id"), str):
            raise MooncakeAdminAPIError("drain job response has no string job_id")
        return payload["job_id"]

    async def query_drain_job(self, job_id: str) -> dict[str, Any]:
        """Return the current status of one drain job."""

        payload = await self._request(
            "GET", "/api/v1/drain_jobs/query", params={"job_id": job_id}
        )
        if not isinstance(payload, dict):
            raise MooncakeAdminAPIError("drain job status response must be an object")
        return payload

