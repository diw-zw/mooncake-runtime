from __future__ import annotations

import pytest

from mooncake_runtime.mooncake.drain import MooncakeStoreDrainer


class FakeMasterClient:
    def __init__(
        self,
        segments,
        job_status="SUCCEEDED",
        final_segments=None,
        job_id="job-1",
        migrated_bytes=125829120,
    ):
        self.segments = segments
        self.final_segments = segments if final_segments is None else final_segments
        self.job_status = job_status
        self.job_id = job_id
        self.migrated_bytes = migrated_bytes
        self.created_jobs = []
        self.queries = 0

    async def get_segments(self):
        # A real Master changes the segment view only after a drain job is
        # accepted; before that it keeps returning the initial state.
        if self.created_jobs:
            return self.final_segments
        return self.segments

    async def create_drain_job(self, segments, target_segments, max_concurrency=4):
        self.created_jobs.append(
            {
                "segments": list(segments),
                "target_segments": list(target_segments),
                "max_concurrency": max_concurrency,
            }
        )
        return self.job_id

    async def query_drain_job(self, job_id):
        self.queries += 1
        return {
            "job_id": job_id,
            "status_name": self.job_status,
            "migrated_bytes": self.migrated_bytes,
        }


def segment(name, status="OK", used=1024, capacity=2048):
    return {
        "segment_name": name,
        "status": status,
        "allocator_used_bytes": used,
        "allocator_capacity_bytes": capacity,
    }


async def test_drain_creates_job_and_verifies_drained_state():
    client = FakeMasterClient(
        segments=[
            segment("10.0.0.2:13458"),
            segment("10.0.0.5:13204"),
            segment("10.0.0.6:13730"),
        ],
        final_segments=[
            segment("10.0.0.2:13458", status="DRAINED", used=0, capacity=0),
            segment("10.0.0.5:13204"),
            segment("10.0.0.6:13730"),
        ],
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0, timeout=1)

    result = await drainer.drain()

    assert result.job_id == "job-1"
    assert result.source_segments == ("10.0.0.2:13458",)
    assert result.target_segments == ("10.0.0.5:13204", "10.0.0.6:13730")
    assert result.migrated_bytes == 125829120
    assert client.created_jobs == [
        {
            "segments": ["10.0.0.2:13458"],
            "target_segments": ["10.0.0.5:13204", "10.0.0.6:13730"],
            "max_concurrency": 4,
        }
    ]


async def test_drain_is_idempotent_when_already_drained():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458", status="DRAINED", used=0, capacity=0)],
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0)

    result = await drainer.drain()

    assert result.already_drained is True
    assert result.job_id is None
    assert client.created_jobs == []


async def test_drain_fails_without_registered_source_segment():
    client = FakeMasterClient(segments=[segment("10.0.0.5:13204")])
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0)

    with pytest.raises(RuntimeError, match="no Mooncake segment is registered"):
        await drainer.drain()


async def test_drain_refuses_to_drain_without_healthy_targets():
    client = FakeMasterClient(
        segments=[
            segment("10.0.0.2:13458"),
            segment("10.0.0.5:13204", status="DRAINED", used=0, capacity=0),
            segment("10.0.0.6:13730", status="DRAINED", used=0, capacity=0),
        ]
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0)

    with pytest.raises(RuntimeError, match="no healthy target segment"):
        await drainer.drain()


async def test_drain_fails_when_job_fails():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458"), segment("10.0.0.5:13204")],
        job_status="FAILED",
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0, timeout=1)

    with pytest.raises(RuntimeError, match="ended in FAILED"):
        await drainer.drain()


async def test_drain_times_out_when_job_never_finishes():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458"), segment("10.0.0.5:13204")],
        job_status="RUNNING",
    )
    drainer = MooncakeStoreDrainer(
        client, "10.0.0.2", poll_interval=0.01, timeout=0.05
    )

    with pytest.raises(TimeoutError, match="did not finish"):
        await drainer.drain()


async def test_drain_requires_drained_status_after_job_success():
    client = FakeMasterClient(
        segments=[segment("10.0.0.2:13458"), segment("10.0.0.5:13204")],
        job_status="SUCCEEDED",
        final_segments=[segment("10.0.0.2:13458"), segment("10.0.0.5:13204")],
    )
    drainer = MooncakeStoreDrainer(client, "10.0.0.2", poll_interval=0, timeout=1)

    with pytest.raises(RuntimeError, match="not DRAINED"):
        await drainer.drain()

