from __future__ import annotations

import asyncio
import logging

import pytest

from mooncake_runtime.events.executor import (
    EventExecutor,
    MemorySignalSource,
    SignalChangedError,
)


SIGNAL = "mooncake.runtime/store=drain"


async def test_run_once_executes_callback_and_clears_signal():
    source = MemorySignalSource({SIGNAL})
    called = []

    async def callback() -> None:
        called.append(SIGNAL)

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=source,
    )

    processed = await executor.run_once()

    assert processed == 1
    assert called == [SIGNAL]
    assert await source.signals() == set()


async def test_run_once_keeps_signal_when_callback_fails():
    source = MemorySignalSource({SIGNAL})

    async def callback() -> None:
        raise RuntimeError("master unavailable")

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=source,
    )

    processed = await executor.run_once()

    assert processed == 0
    assert await source.signals() == {SIGNAL}


async def test_run_once_cooldown_suppresses_repeated_signal():
    source = MemorySignalSource({SIGNAL})
    calls = []

    async def callback() -> None:
        calls.append(SIGNAL)

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=source,
        signal_interval=60,
    )

    assert await executor.run_once() == 1
    await source.add(SIGNAL)

    # A stale Kubernetes label view can re-show a just-cleared signal.
    assert await executor.run_once() == 0
    assert calls == [SIGNAL]
    assert await source.signals() == {SIGNAL}


async def test_run_once_ignores_signal_value_changes(caplog):
    class ChangedSource(MemorySignalSource):
        async def clear(self, signal: str) -> None:
            raise SignalChangedError("controller rewrote the label")

    changed = ChangedSource({SIGNAL})

    async def callback() -> None:
        return None

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=changed,
        logger=logging.getLogger("test.signal-changed"),
    )

    with caplog.at_level(logging.WARNING, logger="test.signal-changed"):
        processed = await executor.run_once()

    # The callback completed and the controller rewrote the label; the
    # executor must not fail the iteration, but the old value stays uncleared.
    assert processed == 1
    assert "signal changed while callback ran" in caplog.text
    assert await changed.signals() == {SIGNAL}


async def test_run_once_notifies_application_after_callback_side_effect():
    source = MemorySignalSource({SIGNAL})
    notified = []

    async def callback() -> None:
        return None

    async def on_processed(signal: str) -> None:
        notified.append(signal)

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=source,
        on_hook_processed=on_processed,
    )

    assert await executor.run_once() == 1
    assert notified == [SIGNAL]


async def test_run_start_retries_transient_failures():
    attempts = []

    async def callback() -> None:
        attempts.append(1)
        if len(attempts) < 2:
            raise RuntimeError("transient")

    executor = EventExecutor(
        start_callbacks=(callback,),
        end_callbacks=(),
        hook_bindings=(),
        signal_source=MemorySignalSource(),
        retry_times=3,
        retry_interval=0,
    )

    await executor.run_start()

    assert len(attempts) == 2


async def test_run_end_is_bounded_by_timeout(caplog):
    started = asyncio.Event()

    async def slow_callback() -> None:
        started.set()
        await asyncio.sleep(10)

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(slow_callback,),
        hook_bindings=(),
        signal_source=MemorySignalSource(),
        end_timeout=0.01,
        logger=logging.getLogger("test.end-timeout"),
    )

    with caplog.at_level(logging.ERROR, logger="test.end-timeout"):
        await executor.run_end()

    assert started.is_set()
    assert "end callback timeout exceeded" in caplog.text


async def test_run_forever_stops_when_event_is_set():
    source = MemorySignalSource({SIGNAL})

    async def callback() -> None:
        return None

    executor = EventExecutor(
        start_callbacks=(),
        end_callbacks=(),
        hook_bindings=((SIGNAL, callback),),
        signal_source=source,
        poll_interval=0.01,
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(executor.run_forever(stop_event))
    await asyncio.sleep(0.05)
    stop_event.set()
    await asyncio.wait_for(task, timeout=1)

    assert await source.signals() == set()

