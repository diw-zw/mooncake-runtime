"""Runtime settings read from environment variables."""

from __future__ import annotations

import os


def event_poll_interval() -> float:
    return float(os.getenv("EVENT_POLL_INTERVAL", "1"))


def event_callback_retry_times() -> int:
    return int(os.getenv("EVENT_CALLBACK_RETRY_TIMES", "60"))


def event_callback_retry_interval() -> float:
    return float(os.getenv("EVENT_CALLBACK_RETRY_INTERVAL", "3"))


def event_end_callback_retry_times() -> int:
    return int(os.getenv("EVENT_END_CALLBACK_RETRY_TIMES", "5"))


def event_end_callback_retry_interval() -> float:
    return float(os.getenv("EVENT_END_CALLBACK_RETRY_INTERVAL", "1"))


def event_end_callback_timeout() -> float:
    return float(os.getenv("EVENT_END_CALLBACK_TIMEOUT", "15"))


def event_signal_interval() -> float:
    return float(os.getenv("EVENT_SIGNAL_INTERVAL", "60"))


def lifecycle_api_timeout() -> float:
    return float(os.getenv("LIFECYCLE_API_TIMEOUT", "10"))


def is_lifecycle_api_insecure() -> bool:
    return os.getenv("LIFECYCLE_API_INSECURE", "false").strip().lower() in {
        "1",
        "true",
        "yes",
    }


def master_admin_url() -> str | None:
    return os.getenv("MOONCAKE_MASTER_ADMIN_URL")


def store_address() -> str | None:
    return os.getenv("MOONCAKE_STORE_ADDRESS") or os.getenv("POD_IP")


def drain_poll_interval() -> float:
    return float(os.getenv("MOONCAKE_DRAIN_POLL_INTERVAL", "3"))


def drain_timeout() -> float:
    return float(os.getenv("MOONCAKE_DRAIN_TIMEOUT", "600"))


def drain_max_concurrency() -> int:
    return int(os.getenv("MOONCAKE_DRAIN_MAX_CONCURRENCY", "4"))

