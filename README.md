# mooncake-runtime

Mooncake transfer-engine runtime that coordinates **store draining with RBG lifecycle hooks**.

When RBG updates or deletes a Mooncake store, it writes a `signalLabel` on the store's
RoleInstance. This runtime observes that signal, drains the store's segments through the
Master admin API, and clears the signal after the data has moved. RBG waits for the cleared
signal before replacing or deleting the store Pod, so no KVCache data is lost during rolling
updates or selective scale-down.

The event handling design follows
[inference-engine-runtime proposal 0014](https://github.com/diw-zw/inference-engine-runtime/tree/main/proposals/0014-event-handling-and-callback-mechanism)
and integrates with the
[RBG RI lifecycle hook mechanism](https://rolebasedgroup.github.io/proposal/2026-11-11-ri-lifecycle/).

## Architecture

```text
RBG RI Controller                Mooncake Master                mooncake-runtime sidecar
      |                                  |                                  |
      | write preUpdate/preDelete        |                                  |
      | signalLabel on RoleInstance      |                                  |
      |--------------------------------- | -------------------------------->|
      |                                  |     poll RoleInstance labels     |
      |                                  |<----------------------------------|
      |                                  |  GET /get_segments_detail         |
      |                                  |<----------------------------------|
      |                                  |  POST /api/v1/drain_jobs          |
      |                                  |<----------------------------------|
      |                                  |  poll /api/v1/drain_jobs/query    |
      |                                  |<----------------------------------|
      | verify source segment DRAINED    |                                  |
      |--------------------------------- | -------------------------------->|
      | clear signalLabel (JSON Patch)   |                                  |
      |<--------------------------------- | ---------------------------------|
      | update / delete the store Pod    |                                  |
```

The runtime has the same three event entries as the inference-engine runtime:

| Entry | Purpose | Mooncake usage |
| --- | --- | --- |
| `start` | Run once at process startup | `master_wait_ready`: wait until Master answers segment discovery |
| `hook` | React to a matched `signalLabel` | `store_drain` for `preUpdate`/`preDelete`, `segment_verify_ready` for `postReady` |
| `end` | Best-effort cleanup at shutdown | Empty by default; draining is controlled by RBG, not SIGTERM |

## Install

```bash
pip install .
mooncake-runtime --events-config /etc/mooncake/events.yaml
```

Or build the sidecar image:

```bash
docker build -t ghcr.io/diw-zw/mooncake-runtime:latest .
```

## Configuration

`events.yaml` binds signals to callbacks (see [examples/events.yaml](examples/events.yaml)):

```yaml
event_callbacks:
  start:
    - master_wait_ready
  hook:
    - signal: "mooncake.runtime/segment=verify"
      callback: segment_verify_ready
    - signal: "mooncake.runtime/store=drain"
      callback: store_drain
```

The matching RBG Role configuration declares when signals are written
(see [examples/mooncake-service-lifecycle.yaml](examples/mooncake-service-lifecycle.yaml)):

```yaml
lifecycle:
  preUpdate:
    signalLabels:
      mooncake.runtime/store: drain
  preDelete:
    signalLabels:
      mooncake.runtime/store: drain
  postReady:
    signalLabels:
      mooncake.runtime/segment: verify
```

The example manifest also contains the ServiceAccount, Role, RoleBinding, and ConfigMap
needed to let the sidecar read and clear RoleInstance labels.

### Inject the sidecar with a runtime profile

[mooncake-profile-injection.yaml](examples/mooncake-profile-injection.yaml) creates a
cluster-scoped `ClusterEngineRuntimeProfile` and a separate `mooncake-demo` RBG in
the existing `mooncake-poc` namespace. Only the Store role references the profile
through `engineRuntimes`. The profile supplies the sidecar and events volume.
The Store role sets `MOONCAKE_MASTER_ADMIN_URL` through `targetContainers[].extraPatches`
so each RBG can point to its own Master.

This example demonstrates injection only. **Updates and scale-down do not wait
for draining.** To enable draining on a controller that supports Role lifecycle
hooks, add the `lifecycle` block above to the Store role alongside `engineRuntimes`.
Both examples share the same ServiceAccount, RBAC resources and events ConfigMap.

### Environment variables

| Variable | Default | Meaning |
| --- | --- | --- |
| `MOONCAKE_MASTER_ADMIN_URL` | required | Master admin API base URL, e.g. `http://s-mooncake-service-mooncake-master:9003` |
| `MOONCAKE_STORE_ADDRESS` | `POD_IP` | Address used to find this store's `segment_name` entries |
| `MOONCAKE_EVENTS_CONFIG` | `/etc/mooncake/events.yaml` | events.yaml path (also `--events-config`) |
| `LIFECYCLE_RI_NAME` | required with hooks | RoleInstance name; in the Stateful example it equals the Pod name |
| `LIFECYCLE_RI_NAMESPACE` | service-account namespace | RoleInstance namespace |
| `LIFECYCLE_API_TIMEOUT` | `10` | Per-request timeout for the Kubernetes API |
| `MOONCAKE_DRAIN_TIMEOUT` | `600` | Wall-clock budget for one drain job, in seconds |
| `MOONCAKE_DRAIN_POLL_INTERVAL` | `3` | Drain-job status polling interval |
| `MOONCAKE_DRAIN_MAX_CONCURRENCY` | `4` | `max_concurrency` passed to the drain job |
| `EVENT_POLL_INTERVAL` | `1` | RoleInstance label polling interval |
| `EVENT_CALLBACK_RETRY_TIMES` / `EVENT_CALLBACK_RETRY_INTERVAL` | `60` / `3` | Retry policy for start callbacks |
| `EVENT_END_CALLBACK_RETRY_TIMES` / `EVENT_END_CALLBACK_RETRY_INTERVAL` | `5` / `1` | Retry policy for end callbacks |
| `EVENT_END_CALLBACK_TIMEOUT` | `15` | Total budget for end callbacks |
| `EVENT_SIGNAL_INTERVAL` | `60` | Minimum interval between two executions of the same signal |

## Drain semantics

`store_drain` is designed to be safe under RBG retries:

1. Discover segments from Master (`GET /get_segments_detail`).
2. Treat the operation as successful if every own segment already reports `DRAINED`.
3. Select every other segment with status `OK` and positive capacity as a target.
4. Create a drain job (`POST /api/v1/drain_jobs`) and poll until `SUCCEEDED`;
   `FAILED`, `CANCELED`, and timeout raise errors.
5. Re-read segment details and require every own segment to report `DRAINED`.
6. Only then clear the signalLabel from the RoleInstance.

If a callback fails or the Kubernetes label-clear request fails, the signalLabel stays in
place. RBG keeps waiting, and the runtime retries on the next poll (subject to
`EVENT_SIGNAL_INTERVAL`). The controller never performs the business operation, and the
runtime never changes workload specs; the only Kubernetes mutation is removing the
signalLabel it processed, using a JSON Patch `test` + `remove` so a controller update
between callback and clear cannot be silently discarded.

## Development

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
pytest
```

## Status

PoC. The drain flow was validated on an RBG-managed Mooncake v0.3.14 deployment
(1 Master + 3 Store) for rolling updates and selective scale-down; this repository
packages that flow as a reusable runtime sidecar.
