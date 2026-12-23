from pathlib import Path

import pytest
import yaml

from mooncake_runtime.events.executor import EventExecutor, MemorySignalSource
from mooncake_runtime.events.loader import load_event_bindings
from mooncake_runtime.mooncake.drain import MooncakeStoreDrainer
from mooncake_runtime.mooncake.plugins import register_mooncake_callbacks
from tests.test_mooncake_drain import FakeMasterClient, segment


@pytest.fixture(scope="module")
def resources():
    examples = Path(__file__).parents[1] / "examples"
    docs = {}
    for path in sorted(examples.glob("*.yaml")):
        for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")):
            key = doc["kind"], doc["metadata"]["name"]
            assert key not in docs, f"Duplicate resource {key} in {path.name}"
            docs[key] = doc
    return docs


def test_example_namespace_rbac_and_client(resources):
    namespace = resources["Namespace", "mooncake-e2e"]["metadata"]["name"]
    for (kind, _), doc in resources.items():
        if kind not in {"Namespace", "ClusterEngineRuntimeProfile"}:
            assert doc["metadata"]["namespace"] == namespace

    group = resources["RoleBasedGroup", "mooncake-service"]
    store = next(role for role in group["spec"]["roles"] if role["name"] == "mooncake-store")
    account = store["standalonePattern"]["template"]["spec"]["serviceAccountName"]
    assert ("ServiceAccount", account) in resources
    binding = resources["RoleBinding", "mooncake-runtime-roleinstance-hooks"]
    assert {"kind": "ServiceAccount", "name": account, "namespace": namespace} in binding["subjects"]
    role = resources[binding["roleRef"]["kind"], binding["roleRef"]["name"]]
    assert any(
        "workloads.x-k8s.io" in rule["apiGroups"]
        and "roleinstances" in rule["resources"]
        and {"get", "patch"} <= set(rule["verbs"])
        for rule in role["rules"]
    )

    client = resources["Pod", "mooncake-client"]
    script = client["spec"]["volumes"][0]["configMap"]["name"]
    assert "kv.py" in resources["ConfigMap", script]["data"]


@pytest.mark.parametrize("hook", ["preUpdate", "preDelete", "postReady"])
async def test_store_profile_consumes_lifecycle_signal(tmp_path, hook, resources):
    group = resources["RoleBasedGroup", "mooncake-service"]
    roles = {role["name"]: role for role in group["spec"]["roles"]}
    assert not roles["mooncake-master"].get("engineRuntimes")
    store = roles["mooncake-store"]
    assert [c["name"] for c in store["standalonePattern"]["template"]["spec"]["containers"]] == ["mooncake"]
    ref, = store["engineRuntimes"]
    profile = resources["ClusterEngineRuntimeProfile", ref["profileName"]]
    sidecar, = profile["spec"]["containers"]
    assert sidecar["name"] == ref["targetContainers"][0]["name"] == "mooncake-runtime"
    mount, = sidecar["volumeMounts"]
    volume = next(v for v in profile["spec"]["volumes"] if v["name"] == mount["name"])
    config = resources["ConfigMap", volume["configMap"]["name"]]
    events = tmp_path / "events.yaml"
    events.write_text(config["data"]["events.yaml"], encoding="utf-8")

    master = FakeMasterClient(
        segments=[segment("10.0.0.1:1000"), segment("10.0.0.2:1000")],
        final_segments=[segment("10.0.0.1:1000", status="DRAINED"), segment("10.0.0.2:1000")],
    )
    registry = {}
    drainer = MooncakeStoreDrainer(master, "10.0.0.1", poll_interval=0, timeout=1)
    register_mooncake_callbacks(master, drainer, registry)
    start, end, bindings = load_event_bindings(events, registry)
    labels = store["lifecycle"][hook]["signalLabels"]
    signals = MemorySignalSource({f"{k}={v}" for k, v in labels.items()})
    executor = EventExecutor(start, end, bindings, signals, retry_times=1)
    await executor.run_start()
    assert await executor.run_once() == 1
    assert await signals.signals() == set()
    assert len(master.created_jobs) == (0 if hook == "postReady" else 1)
