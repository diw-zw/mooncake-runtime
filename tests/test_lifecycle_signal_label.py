from __future__ import annotations

import pytest

from mooncake_runtime.lifecycle.signal_label import (
    KubernetesSignalLabelSource,
    _escape_json_pointer,
)


def test_escape_json_pointer_escapes_label_key_characters():
    assert _escape_json_pointer("mooncake.runtime/store") == "mooncake.runtime~1store"
    assert _escape_json_pointer("a~b/c") == "a~0b~1c"


def test_signal_label_source_builds_roleinstance_url(monkeypatch):
    monkeypatch.setenv("LIFECYCLE_RI_NAME", "mooncake-service-mooncake-store-2")
    monkeypatch.setenv("LIFECYCLE_RI_NAMESPACE", "mooncake-poc")
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")

    source = KubernetesSignalLabelSource()

    assert source._url() == (
        "https://10.96.0.1:443/apis/workloads.x-k8s.io/v1alpha2"
        "/namespaces/mooncake-poc/roleinstances/mooncake-service-mooncake-store-2"
    )


def test_signal_label_source_requires_identity(monkeypatch):
    monkeypatch.delenv("LIFECYCLE_RI_NAME", raising=False)
    monkeypatch.delenv("LIFECYCLE_RI_NAMESPACE", raising=False)
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)

    with pytest.raises(ValueError, match="RoleInstance name, namespace"):
        KubernetesSignalLabelSource()
