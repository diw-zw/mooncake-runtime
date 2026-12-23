"""Command-line entry point for the Mooncake lifecycle runtime."""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
from pathlib import Path

from mooncake_runtime import envs
from mooncake_runtime.events.executor import EventExecutor, SignalSource
from mooncake_runtime.events.loader import load_event_bindings
from mooncake_runtime.events.registry import callback_plugins
from mooncake_runtime.lifecycle.signal_label import KubernetesSignalLabelSource
from mooncake_runtime.logger import configure_logging, init_logger
from mooncake_runtime.mooncake.drain import MooncakeStoreDrainer
from mooncake_runtime.mooncake.master_client import MooncakeMasterAdminClient
from mooncake_runtime.mooncake.plugins import register_mooncake_callbacks


class MooncakeRuntimeApplication:
    """Run event callbacks for one Mooncake store."""

    def __init__(
        self,
        events_config: str | Path,
        signal_source: SignalSource | None = None,
        master_admin_url: str | None = None,
        source_address: str | None = None,
        poll_interval: float | None = None,
        retry_times: int | None = None,
        retry_interval: float | None = None,
        signal_interval: float | None = None,
        end_retry_times: int | None = None,
        end_retry_interval: float | None = None,
        end_timeout: float | None = None,
        drain_poll_interval: float | None = None,
        drain_timeout: float | None = None,
        drain_max_concurrency: int | None = None,
    ):
        self.events_config = Path(events_config)
        self.logger = init_logger("mooncake_runtime.app")

        resolved_master_url = master_admin_url or envs.master_admin_url()
        resolved_source_address = source_address or envs.store_address()
        if not resolved_master_url:
            raise ValueError(
                "MOONCAKE_MASTER_ADMIN_URL is required, for example "
                "http://s-mooncake-service-mooncake-master:9003"
            )
        if not resolved_source_address:
            raise ValueError(
                "MOONCAKE_STORE_ADDRESS or POD_IP is required to identify this store"
            )

        self.master_client = MooncakeMasterAdminClient(
            resolved_master_url,
            timeout=envs.lifecycle_api_timeout(),
        )
        self.drainer = MooncakeStoreDrainer(
            self.master_client,
            resolved_source_address,
            poll_interval=(
                drain_poll_interval
                if drain_poll_interval is not None
                else envs.drain_poll_interval()
            ),
            timeout=drain_timeout if drain_timeout is not None else envs.drain_timeout(),
            max_concurrency=(
                drain_max_concurrency
                if drain_max_concurrency is not None
                else envs.drain_max_concurrency()
            ),
        )

        # Build an application-local registry. Callbacks registered by an
        # embedder through the public register_callback() API are preserved;
        # assembling an application must not erase global plugin state.
        plugins = dict(callback_plugins)
        register_mooncake_callbacks(self.master_client, self.drainer, plugins)

        start_callbacks, end_callbacks, hook_bindings = load_event_bindings(
            self.events_config, plugins=plugins
        )
        self.signal_source = (
            signal_source
            if signal_source is not None
            else self._select_signal_source(hook_bindings)
        )

        self.executor = EventExecutor(
            start_callbacks=start_callbacks,
            end_callbacks=end_callbacks,
            hook_bindings=hook_bindings,
            signal_source=self.signal_source,
            poll_interval=poll_interval if poll_interval is not None else envs.event_poll_interval(),
            retry_times=retry_times if retry_times is not None else envs.event_callback_retry_times(),
            retry_interval=retry_interval
            if retry_interval is not None
            else envs.event_callback_retry_interval(),
            signal_interval=signal_interval
            if signal_interval is not None
            else envs.event_signal_interval(),
            end_retry_times=end_retry_times
            if end_retry_times is not None
            else envs.event_end_callback_retry_times(),
            end_retry_interval=end_retry_interval
            if end_retry_interval is not None
            else envs.event_end_callback_retry_interval(),
            end_timeout=end_timeout if end_timeout is not None else envs.event_end_callback_timeout(),
        )

        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task | None = None

    @staticmethod
    def _select_signal_source(hook_bindings) -> SignalSource:
        """Select the signal source and fail fast on missing configuration."""

        mode = os.getenv("LIFECYCLE_SIGNAL_SOURCE", "kubernetes")
        if mode != "kubernetes":
            raise ValueError(
                f"unsupported LIFECYCLE_SIGNAL_SOURCE: {mode!r}; only kubernetes is supported"
            )
        if not hook_bindings:
            # Without hooks there is no signal to observe; any source works.
            if os.getenv("LIFECYCLE_RI_NAME"):
                return KubernetesSignalLabelSource()
            return _NoopSignalSource()
        return KubernetesSignalLabelSource()

    async def start(self) -> None:
        validate = getattr(self.signal_source, "validate", None)
        if validate is not None:
            await validate()
        await self.executor.run_start()
        self._loop_task = asyncio.create_task(
            self.executor.run_forever(self._stop_event),
            name="mooncake-event-executor",
        )

    async def stop(self) -> None:
        self._stop_event.set()
        task = self._loop_task
        self._loop_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                self.logger.exception("event executor stopped with an error")
        await self.executor.run_end()

    async def run(self) -> None:
        await self.start()
        stop_request = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_request.set)
            except NotImplementedError:
                # Windows and some test environments do not support handlers.
                pass
        await stop_request.wait()
        await self.stop()


class _NoopSignalSource:
    """A no-op source used when no hook callbacks are configured."""

    async def signals(self) -> set[str]:
        return set()

    async def clear(self, signal: str) -> None:
        return None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="mooncake-runtime",
        description="Run Mooncake lifecycle event callbacks for one RBG-managed store",
    )
    parser.add_argument(
        "--events-config",
        default=os.getenv("MOONCAKE_EVENTS_CONFIG", "/etc/mooncake/events.yaml"),
        help="Path to events.yaml (default: $MOONCAKE_EVENTS_CONFIG or /etc/mooncake/events.yaml)",
    )
    parser.add_argument(
        "--log-level",
        default=os.getenv("MOONCAKE_RUNTIME_LOG_LEVEL", "INFO"),
        help="Log level (default: INFO)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging(args.log_level)
    try:
        application = MooncakeRuntimeApplication(events_config=args.events_config)
    except Exception as exc:
        print(f"mooncake-runtime startup failed: {exc}", file=sys.stderr)
        return 2

    try:
        asyncio.run(application.run())
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

