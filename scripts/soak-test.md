# Five-node container soak

`scripts/soak.py` starts five real release-build PunkFS processes in five separate Docker containers on a dedicated temporary bridge. The test controller uses a small Python agent in each container to exercise *that container's* private FUSE mount. Node-to-node RPC/control/work traffic goes across the bridge, not the host's loopback. All containers share one kernel and one physical machine: this is not a LAN benchmark or a substitute for physical-host testing.

## Run

```sh
cargo build --release --locked --offline
./scripts/soak.py --short --seed 73022    # accelerated 90 seconds
./scripts/soak.py --seed 73022            # six one-hour workload cycles
```

Default image is the existing local `python:3.12-slim`; it is **never automatically pulled**. The host release binary and `/usr/bin/fusermount3` are mounted read-only. Override `--image` or `--binary` as needed. `--host` retains the simpler direct-process harness for diagnosis. `--help` shows timing, size and disk-budget overrides.

Requires Docker daemon access, a compatible Linux image/libc, `/dev/fuse` and `fusermount3`. Each non-root test container gets `/dev/fuse`, `CAP_SYS_ADMIN`, and Docker's `label=disable` SELinux exception. It does **not** use `--privileged`, expose peer services to the host, or change global mount propagation. Agent ports are bound to host `127.0.0.1` only. Docker bridge isolation is not a security boundary against other privileged Docker users; use only on a trusted development host. The temporary bridge, container names and labels have a random run identifier; cleanup targets only those resources. Bind-mounted directories are owned by the invoking UID.

## Workload and faults

Five independent backing roots and persistent catalogs are seeded before startup. Every node uses static peers on the bridge. The processes stay up across hour boundaries except for scheduled outages. Concurrent workers perform:

- creates with peer visibility checks and a bounded working set;
- non-overlapping small writes and reads using multiple long-lived open handles;
- concurrent append records with an acknowledged-record oracle;
- remote streaming writes, fsync, reads and SHA-256 verification of 64 MiB files;
- chmod and rename with an existing remote handle and metadata-visibility observations.

Each node receives a staggered, jittered outage. In a normal run the first starts between 5 and 45 minutes, then after each recovery a new one is scheduled 45–75 minutes later. An outage kills the entire container and retains its backing and catalog for a restart after a random 1–5 minutes. At most two are offline simultaneously; extra outages are deferred. An outage is not started if it cannot finish within the workload deadline. Restart uses the same identity, data and catalog; bridge IPs may change. Offline-create probes assert fail-closed behavior. Long-lived handles are closed/reopened on generation changes; uncertain mutations are **never replayed**.

The short mode uses the same logic but a 90-second workload, 15-second cycles, 4 MiB streams, 2–5-second outages and shorter workload periods. A seed reproduces random choices, not thread interleavings or exact timing. Metadata and creation visibility measurements may cause normal on-demand refresh; best-effort hint delivery is not asserted to be exact or durable.

## Results and safety

Artifacts default to `.docs/soak/<timestamp>-<seed>/`: `events.jsonl`, atomic `report.json` checkpoints, per-start process logs, and each node's PunkFS JSONL logs and catalog. The binary, controller and agent are copied into `run/` with SHA-256 hashes; Docker image is pinned by local image ID, so later edits, builds or retagging cannot change restarted nodes. `report.json` records counts, latency histogram buckets, failures, uncertain mutations, FD/RSS/socket high-water values, and coarse pair TCP counts. Pair counts include control and namespace RPC connections as well as work; they do **not** establish the number of work connections. Retained-log warning/drop counts can undercount because node logs rotate. Telemetry and controller overhead affect measured latencies.

The test uses fixed-size stream files and removes older created files. It preflights free space and checks a 4 GiB logical test-data/log budget plus a 1 GiB host-free-space floor at each resource sample. Exceeding either stops the run and retains artifacts; these periodic checks cannot prevent a sudden external disk fill. Container backings are measured from the host's raw bind directories, never by traversing the FUSE view. Host mode reports an estimate. Successful runs remove test backing data by default after all containers/mounts stop; `--keep-data`, a failure, an interrupt or an uncertain mutation preserves it. Catalogs and logs remain.

For a detached run, save the controller PID and console output separately. Check `report.json` during the run; use the `finished` event in `events.jsonl` as the definitive completion and interruption status. To request cleanup use `kill -TERM <controller-pid>` and wait for it to exit; do not independently delete its network or containers while it runs.

Exit codes: 0 = no unexpected failures or uncertain mutations; 1 = unexpected failure; 2 = no unexpected failure but one or more mutations had an uncertain outcome; 130 = interrupted. Exit 2 is **inconclusive**, not a pass. Final verification checks acknowledged appends and known small-file regions; regions affected by uncertain writes and incomplete streams are reported separately. Stopping the controller with SIGTERM or SIGINT initiates cleanup. After a hard controller kill, identify only the test's random-labeled containers/network before removing them.
