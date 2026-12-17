from __future__ import annotations

import pytest

from mooncake_runtime.events.loader import load_event_bindings
from mooncake_runtime.events.models import (
    EventConfigError,
    parse_event_callbacks,
    parse_signal,
)
from mooncake_runtime.events.registry import register_callback


def test_parse_signal_normalizes_whitespace():
    assert parse_signal(" mooncake.runtime/store = drain ") == "mooncake.runtime/store=drain"


def test_parse_signal_rejects_invalid_values():
    for value in ("mooncake.runtime/store", "mooncake.runtime/store=drain=extra", "=drain", "key="):
        with pytest.raises(EventConfigError):
            parse_signal(value)
    with pytest.raises(EventConfigError):
        parse_signal(123)


def test_parse_event_callbacks_accepts_empty_configuration():
    config = parse_event_callbacks(None)
    assert config.start == ()
    assert config.end == ()
    assert config.hook == ()


def test_parse_event_callbacks_rejects_unknown_fields():
    with pytest.raises(EventConfigError, match="unknown event_callbacks fields"):
        parse_event_callbacks({"unknown": []})


def test_parse_event_callbacks_rejects_duplicate_signals():
    with pytest.raises(EventConfigError, match="duplicate signal binding"):
        parse_event_callbacks(
            {
                "hook": [
                    {"signal": "a=b", "callback": "one"},
                    {"signal": "a=b", "callback": "two"},
                ]
            }
        )


def test_parse_event_callbacks_rejects_duplicate_start_names():
    with pytest.raises(EventConfigError, match="duplicate callback names"):
        parse_event_callbacks({"start": ["one", "one"]})


def test_load_event_bindings_resolves_registered_plugins(tmp_path):
    async def callback() -> None:
        return None

    registry = {}
    register_callback("store_drain", registry=registry)(callback)
    path = tmp_path / "events.yaml"
    path.write_text(
        "event_callbacks:\n"
        "  start: [store_drain]\n"
        "  hook:\n"
        "    - signal: 'mooncake.runtime/store=drain'\n"
        "      callback: store_drain\n",
        encoding="utf-8",
    )

    start, end, hooks = load_event_bindings(path, plugins=registry)

    assert start == (callback,)
    assert end == ()
    assert hooks == (("mooncake.runtime/store=drain", callback),)


def test_load_event_bindings_rejects_unknown_callbacks(tmp_path):
    path = tmp_path / "events.yaml"
    path.write_text("event_callbacks:\n  start: [missing]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="unknown callback plugins"):
        load_event_bindings(path, plugins={})


def test_load_event_bindings_requires_event_callbacks_root(tmp_path):
    path = tmp_path / "events.yaml"
    path.write_text("other: {}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="must contain an event_callbacks object"):
        load_event_bindings(path, plugins={})

