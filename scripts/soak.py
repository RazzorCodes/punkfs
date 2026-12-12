#!/usr/bin/env python3
"""Opt-in, real-process five-node PunkFS soak. See scripts/soak-test.md.

No third-party Python packages are needed. Never replay an uncertain mutation.
The seed, checkpoints, process logs and a final JSON report are kept in --artifacts.
"""
import argparse
import base64
import collections
import dataclasses
import errno
import hashlib
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NODES = 5
BLOCK = 256 * 1024
LATENCY_MS = (1, 5, 20, 100, 500, 1000, 5000, 30000)


def duration(seconds):
    return round(seconds, 3)


def is_mounted(path):
    # stat()/ismount() can return false for a dead FUSE endpoint even while
    # it remains mounted. mountinfo is authoritative for cleanup and restart.
    encoded = str(path).replace("\\", "\\134").replace(" ", "\\040").replace("\t", "\\011").replace("\n", "\\012")
    with open("/proc/self/mountinfo") as mounts:
        return any(line.split()[4] == encoded for line in mounts)


class Reporter:
    def __init__(self, path, seed):
        self.path = path
        self.seed = seed
        self.lock = threading.Lock()
        self.counts = collections.Counter()
        self.latencies = collections.defaultdict(collections.Counter)
        self.failures = []
        self.uncertain = []
        self.resources = {}
        self.start = time.monotonic()
        self.output = (path / "events.jsonl").open("a", buffering=1)

    def emit(self, event, **fields):
        record = {"time": time.time(), "elapsed_s": duration(time.monotonic() - self.start), "event": event, **fields}
        with self.lock:
            self.output.write(json.dumps(record, sort_keys=True) + "\n")
        print(json.dumps(record, sort_keys=True), flush=True)

    def count(self, key, amount=1):
        with self.lock:
            self.counts[key] += amount

    def observe(self, name, started):
        elapsed = (time.monotonic() - started) * 1000
        bucket = next((str(bound) for bound in LATENCY_MS if elapsed <= bound), ">30000")
        with self.lock:
            self.latencies[name][bucket] += 1

    def failure(self, operation, error, **fields):
        item = {"operation": operation, "error": str(error), **fields}
        with self.lock:
            self.counts["unexpected_failures"] += 1
            if len(self.failures) < 1000:
                self.failures.append(item)
        self.emit("failure", **item)

    def unknown(self, operation, **fields):
        item = {"operation": operation, **fields}
        with self.lock:
            self.counts["uncertain_mutations"] += 1
            if len(self.uncertain) < 1000:
                self.uncertain.append(item)
        self.emit("uncertain_mutation", **item)

    def report(self, final=False):
        with self.lock:
            data = {"seed": self.seed, "elapsed_s": duration(time.monotonic() - self.start),
                    "final": final, "counts": dict(self.counts),
                    "latency_histogram_ms_upper_bound": {k: dict(v) for k, v in self.latencies.items()},
                    "resources_high_water": dict(self.resources), "failures": list(self.failures),
                    "uncertain_mutations": list(self.uncertain)}
        temp = self.path / "report.json.tmp"
        temp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
        temp.replace(self.path / "report.json")
        return data


@dataclasses.dataclass
class Node:
    number: int
    port: int
    root: Path
    state_dir: Path
    proc: subprocess.Popen | None = None
    online: bool = False
    epoch: int = 0
    starts: int = 0
    output: object = None
    lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)

    @property
    def id(self):
        return f"soak-{self.number}"

    def snapshot(self):
        with self.lock:
            return self.online, self.epoch

    def transition(self, online):
        with self.lock:
            self.epoch += 1
            self.online = online

    def start(self, binary, ports, reporter, stop):
        self.starts += 1
        log = self.state_dir / f"node-{self.starts}.jsonl"
        self.output = (self.state_dir / f"process-{self.starts}.log").open("ab", buffering=0)
        command = [str(binary), str(self.root), self.id, "--listen", f"127.0.0.1:{self.port}",
                   "--db-path", str(self.state_dir / "catalog.redb")]
        command += [f"soak-{i}=http://127.0.0.1:{port}" for i, port in enumerate(ports) if i != self.number]
        env = os.environ.copy()
        env.update(PUNKFS_LOG_DESTINATION="file", PUNKFS_LOG_LEVEL="info", PUNKFS_LOG_FILE=str(log))
        self.proc = subprocess.Popen(command, stdout=self.output, stderr=subprocess.STDOUT, env=env)
        end = time.monotonic() + 20
        while not is_mounted(self.root):
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.id} exited at startup ({self.proc.returncode}); see {self.output.name}")
            if stop.is_set() or time.monotonic() >= end:
                raise RuntimeError(f"{self.id} did not mount; see {self.output.name}")
            time.sleep(0.05)
        reporter.emit("node_mounted", node=self.id, pid=self.proc.pid, start=self.starts)

    def enrolled(self):
        path = self.state_dir / f"node-{self.starts}.jsonl"
        try:
            with path.open() as source:
                return {entry.get("fields", {}).get("peer_id") for line in source
                        if (entry := json.loads(line)).get("component") == "peer.control"
                        and entry.get("message") == "peer enrolled"}
        except (FileNotFoundError, json.JSONDecodeError):
            return set()

    def stop(self, reporter, crash=False):
        self.transition(False)
        proc = self.proc
        if proc is not None and proc.poll() is None:
            proc.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
            try:
                proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                reporter.failure("node_shutdown", "SIGTERM timed out", node=self.id)
                proc.kill()
                proc.wait(timeout=5)
        if proc is not None and not crash and proc.returncode not in (0, None):
            reporter.failure("node_shutdown", f"exit {proc.returncode}", node=self.id)
        if is_mounted(self.root):
            result = subprocess.run(["fusermount3", "-u", "-z", str(self.root)], capture_output=True, text=True)
            if result.returncode != 0 or is_mounted(self.root):
                reporter.failure("unmount", result.stderr or "mount still present", node=self.id)
        if self.output:
            self.output.close()
            self.output = None
        self.proc = None
        reporter.emit("node_stopped", node=self.id, status=None if proc is None else proc.returncode, crash=crash)


class ContainerNode(Node):
    def __init__(self, number, port, root, state_dir, args, network, token, passwd):
        super().__init__(number, port, root, state_dir)
        self.args, self.network, self.token, self.passwd = args, network, token, passwd
        self.container = f"{network}-n{number}"
        self.fs = None

    def start(self, binary, ports, reporter, stop):
        self.starts += 1
        self.output = (self.state_dir / f"process-{self.starts}.log").open("ab", buffering=0)
        command = ["docker", "run", "--rm", "--pull=never", "--name", self.container,
                   "--label", f"io.punkfs.soak={self.network}",
                   "--network", self.network, "--network-alias", self.id,
                   "--publish", f"127.0.0.1:{self.port}:19090",
                   "--user", f"{os.getuid()}:{os.getgid()}", "--device", "/dev/fuse",
                   "--cap-add", "SYS_ADMIN", "--security-opt", "label=disable",
                   "--volume", f"{self.root}:/data/root",
                   "--volume", f"{self.state_dir}:/state",
                   "--volume", f"{binary}:/usr/local/bin/punkfs:ro",
                   "--volume", "/usr/bin/fusermount3:/usr/bin/fusermount3:ro",
                   "--volume", f"{self.args.agent_script}:/agent.py:ro",
                   "--volume", f"{self.passwd}:/etc/passwd:ro",
                   self.args.image, "python", "-u", "/agent.py",
                   "--node", str(self.number), "--start", str(self.starts), "--token", self.token]
        self.proc = subprocess.Popen(command, stdout=self.output, stderr=subprocess.STDOUT)
        end = time.monotonic() + 35
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.id} container exited at startup ({self.proc.returncode}); see {self.output.name}")
            try:
                if self.fs.rpc(self.number, "ping")["ready"]:
                    break
            except OSError:
                pass
            if stop.is_set() or time.monotonic() >= end:
                raise RuntimeError(f"{self.id} container agent did not become ready; see {self.output.name}")
            stop.wait(.1)
        reporter.emit("node_mounted", node=self.id, container=self.container, start=self.starts)

    def stop(self, reporter, crash=False):
        self.transition(False)
        proc = self.proc
        if proc is not None and proc.poll() is None:
            command = ["docker", "kill", "--signal", "KILL", self.container] if crash else ["docker", "stop", "--time", "15", self.container]
            result = subprocess.run(command, capture_output=True, text=True, timeout=25)
            if result.returncode != 0:
                reporter.failure("container_stop", result.stderr.strip(), node=self.id)
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                reporter.failure("container_stop", "docker run did not exit", node=self.id)
                proc.kill()
                proc.wait(timeout=5)
        if proc is not None and not crash and proc.returncode not in (0, None):
            reporter.failure("node_shutdown", f"container exit {proc.returncode}", node=self.id)
        # --rm is asynchronous on some Docker versions; wait until its name is
        # released before trying to re-create it with the same durable data.
        end = time.monotonic() + 10
        while subprocess.run(["docker", "container", "inspect", self.container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
            if time.monotonic() >= end:
                reporter.failure("container_cleanup", "container was not removed", node=self.id)
                break
            time.sleep(.1)
        if self.output:
            self.output.close()
            self.output = None
        self.proc = None
        reporter.emit("node_stopped", node=self.id, status=None if proc is None else proc.returncode, crash=crash)


def reserve_ports():
    sockets = []
    try:
        for _ in range(NODES):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def wait_until(predicate, timeout, stop):
    end = time.monotonic() + timeout
    while not predicate():
        if stop.is_set() or time.monotonic() >= end:
            return False
        stop.wait(0.1)
    return True


class HostFS:
    def open(self, node, path, flags, mode=0o600): return os.open(path, flags, mode)
    def close(self, fd): os.close(fd)
    def pread(self, fd, size, offset): return os.pread(fd, size, offset)
    def pwrite(self, fd, data, offset): return os.pwrite(fd, data, offset)
    def write(self, fd, data): return os.write(fd, data)
    def fsync(self, fd): os.fsync(fd)
    def chmod(self, node, path, mode): os.chmod(path, mode)
    def rename(self, node, source, dest): os.rename(source, dest)
    def unlink(self, node, path): os.unlink(path)
    def exists(self, node, path): return Path(path).exists()
    def stat_mode(self, node, path): return os.stat(path).st_mode


class ContainerFS:
    def __init__(self, nodes, ports, token):
        self.nodes, self.ports, self.token = nodes, ports, token
        self.local = threading.local()

    def path(self, node, path):
        return str(Path(path).relative_to(self.nodes[node].root))

    def rpc(self, node, op, **args):
        connections = getattr(self.local, "connections", None)
        if connections is None:
            connections = self.local.connections = {}
        try:
            epoch = self.nodes[node].snapshot()[1]
            if node in connections and connections[node][2] != epoch:
                old = connections.pop(node)
                old[1].close()
                old[0].close()
            if node not in connections:
                sock = socket.create_connection(("127.0.0.1", self.ports[node]), timeout=15)
                connections[node] = (sock, sock.makefile("rwb"), epoch)
            stream = connections[node][1]
            request = {"token": self.token, "op": op, **args}
            stream.write(json.dumps(request, separators=(",", ":")).encode() + b"\n")
            stream.flush()
            line = stream.readline(2 * 1024 * 1024)
            if not line:
                raise OSError(errno.ECONNABORTED, "container agent disconnected")
            response = json.loads(line)
        except (OSError, ValueError) as exc:
            pair = connections.pop(node, None)
            if pair:
                try:
                    pair[1].close()
                    pair[0].close()
                except OSError:
                    pass
            raise OSError(errno.ECONNABORTED, f"container agent RPC: {exc}") from exc
        if "errno" in response:
            raise OSError(response["errno"], response["error"])
        return response["ok"]

    def open(self, node, path, flags, mode=0o600):
        return (node, self.rpc(node, "open", path=self.path(node, path), flags=flags, mode=mode))
    def close(self, fd): self.rpc(fd[0], "close", fd=fd[1])
    def pread(self, fd, size, offset):
        return base64.b64decode(self.rpc(fd[0], "pread", fd=fd[1], size=size, offset=offset))
    def pwrite(self, fd, data, offset):
        return self.rpc(fd[0], "pwrite", fd=fd[1], data=base64.b64encode(data).decode(), offset=offset)
    def write(self, fd, data):
        return self.rpc(fd[0], "write", fd=fd[1], data=base64.b64encode(data).decode())
    def fsync(self, fd): self.rpc(fd[0], "fsync", fd=fd[1])
    def chmod(self, node, path, mode): self.rpc(node, "chmod", path=self.path(node, path), mode=mode)
    def rename(self, node, source, dest):
        self.rpc(node, "rename", path=self.path(node, source), dest=self.path(node, dest))
    def unlink(self, node, path): self.rpc(node, "unlink", path=self.path(node, path))
    def exists(self, node, path):
        try:
            self.stat_mode(node, path)
            return True
        except FileNotFoundError:
            return False
    def stat_mode(self, node, path): return self.rpc(node, "stat", path=self.path(node, path))["mode"]


def close_fd(fs, fd, reporter, expected=False):
    # On Linux close consumes the descriptor even if a failed FUSE unmount
    # reports ENOTCONN; retrying close could close an unrelated reused fd.
    try:
        fs.close(fd)
    except OSError as exc:
        if expected:
            reporter.count("close.interrupted")
        else:
            reporter.failure("close", exc)


def full_write(fs, fd, data, offset=None):
    done = 0
    while done < len(data):
        n = fs.write(fd, data[done:]) if offset is None else fs.pwrite(fd, data[done:], offset + done)
        if n <= 0:
            raise OSError(errno.EIO, "zero-length write")
        done += n
    return done


def full_read(fs, fd, size, offset=0):
    pieces = []
    while size:
        data = fs.pread(fd, min(size, BLOCK), offset)
        if not data:
            break
        pieces.append(data)
        offset += len(data)
        size -= len(data)
    return b"".join(pieces)


class Workload:
    def __init__(self, nodes, args, reporter, stop, fs):
        self.nodes, self.args, self.reporter, self.stop, self.fs = nodes, args, reporter, stop, fs
        self.locks = [threading.Lock() for _ in nodes]
        self.small = [bytearray(bytes([i + 1]) * 4096) for i in range(NODES)]
        self.dirty = [set() for _ in nodes]
        self.stream_locks = [threading.Lock() for _ in nodes]
        self.stream_dirty = [False] * NODES
        self.append_lock = threading.Lock()
        self.acknowledged = [set() for _ in nodes]
        self.uncertain_append = [set() for _ in nodes]
        self.threads = []

    def path(self, opener, owner, kind):
        return self.nodes[opener].root / f"{kind}-{owner}.dat"

    def stable(self, indices, snapshots):
        return all(self.nodes[i].snapshot() == snapshots[i] and snapshots[i][0] for i in indices)

    def snapshots(self):
        return [node.snapshot() for node in self.nodes]

    def operation_error(self, op, error, involved, before, mutation=False, detail=None):
        if mutation:
            self.reporter.unknown(op, detail=detail, error=str(error))
        if not self.stable(involved, before) or self.stop.is_set():
            self.reporter.count(op + ".interrupted")
        else:
            self.reporter.failure(op, error, detail=detail)

    def spawn(self, name, fn, *args):
        def run():
            try:
                fn(*args)
            except Exception as exc:
                self.reporter.failure(name, exc, traceback=traceback.format_exc())
                self.stop.set()
        thread = threading.Thread(target=run, name=name, daemon=True)
        self.threads.append(thread)
        thread.start()

    def small_writer(self, opener):
        rng = random.Random(self.args.seed + 1000 + opener)
        owner = (opener + 1) % NODES
        while not self.stop.wait(rng.uniform(.35, 1.2)):
            before = self.snapshots()
            if not before[opener][0] or not before[owner][0]:
                continue
            offset = rng.randrange(64) * 64
            data = rng.randbytes(64)
            start = time.monotonic()
            fd = None
            mutated = False
            try:
                with self.locks[owner]:
                    fd = self.fs.open(opener, self.path(opener, owner, "small"), os.O_RDWR)
                    mutated = True
                    full_write(self.fs, fd, data, offset)
                    self.small[owner][offset:offset + 64] = data
                    self.dirty[owner].discard(offset)
                self.reporter.count("small_write.ok")
            except OSError as exc:
                if mutated:
                    with self.locks[owner]:
                        self.dirty[owner].add(offset)
                self.operation_error("small_write", exc, (opener, owner), before, mutated, f"{owner}:{offset}")
            finally:
                if fd is not None:
                    close_fd(self.fs, fd, self.reporter, expected=not self.stable((opener, owner), before) or self.stop.is_set())
                self.reporter.observe("small_write", start)

    def held_readers(self, opener):
        rng = random.Random(self.args.seed + 2000 + opener)
        targets = [(opener + 1) % NODES, (opener + 2) % NODES]
        fds = {}
        try:
            while not self.stop.wait(.4):
                before = self.snapshots()
                if not before[opener][0]:
                    continue
                for owner in targets:
                    # Keep the old descriptor across an outage and try it once;
                    # only then explicitly close/reopen on the new generation.
                    old = fds.get(owner)
                    if old and (old[1] != before[opener][1] or old[2] != before[owner][1]):
                        try:
                            self.fs.pread(old[0], 1, 0)
                        except OSError:
                            self.reporter.count("held_read.generation_lost")
                        del fds[owner]
                        close_fd(self.fs, old[0], self.reporter, expected=True)
                    if not before[owner][0]:
                        continue
                    start = time.monotonic()
                    try:
                        if owner not in fds:
                            fd = self.fs.open(opener, self.path(opener, owner, "small"), os.O_RDWR)
                            fds[owner] = (fd, before[opener][1], before[owner][1])
                            self.reporter.count("held_open.ok")
                        offset = rng.randrange(64) * 64
                        with self.locks[owner]:
                            got = full_read(self.fs, fds[owner][0], 64, offset)
                            if offset not in self.dirty[owner] and got != self.small[owner][offset:offset + 64]:
                                raise ValueError(f"content mismatch owner={owner}, offset={offset}")
                        self.reporter.count("held_read.ok")
                    except (OSError, ValueError) as exc:
                        self.operation_error("held_read", exc, (opener, owner), before)
                        if owner in fds:
                            close_fd(self.fs, fds.pop(owner)[0], self.reporter, expected=not self.stable((opener, owner), before) or self.stop.is_set())
                    finally:
                        self.reporter.observe("held_read", start)
        finally:
            for fd, _, _ in fds.values():
                close_fd(self.fs, fd, self.reporter, expected=True)

    def append(self, opener):
        rng = random.Random(self.args.seed + 3000 + opener)
        owner = opener % 2
        sequence = 0
        while not self.stop.wait(rng.uniform(.8, 2.0)):
            before = self.snapshots()
            if not before[opener][0] or not before[owner][0]:
                continue
            sequence += 1
            record = f"{opener:02d}:{sequence:012d}\n".encode()
            start = time.monotonic()
            fd = None
            attempted = False
            try:
                fd = self.fs.open(opener, self.path(opener, owner, "append"), os.O_WRONLY | os.O_APPEND)
                attempted = True
                written = self.fs.write(fd, record)
                if written != len(record):
                    raise OSError(errno.EIO, f"short append: {written}/{len(record)}")
                with self.append_lock:
                    self.acknowledged[owner].add(record)
                self.reporter.count("append.ok")
            except OSError as exc:
                if attempted:
                    with self.append_lock:
                        self.uncertain_append[owner].add(record)
                self.operation_error("append", exc, (opener, owner), before, attempted, record.decode().strip())
            finally:
                if fd is not None:
                    close_fd(self.fs, fd, self.reporter, expected=not self.stable((opener, owner), before) or self.stop.is_set())
                self.reporter.observe("append", start)

    def creation(self, owner):
        rng = random.Random(self.args.seed + 4000 + owner)
        sequence = 0
        while not self.stop.wait(rng.uniform(.8, 1.2) * self.args.create_period):
            before = self.snapshots()
            if not before[owner][0]:
                continue
            if not all(item[0] for item in before):
                if any(not before[i][0] and self.nodes[i].proc is None for i in range(NODES)):
                    self.probe_fail_closed(owner, before, sequence)
                continue
            sequence += 1
            rel = f"created-{owner}/item-{sequence:06d}"
            payload = f"seed={self.args.seed} owner={owner} sequence={sequence}\n".encode()
            fd = None
            attempted = False
            start = time.monotonic()
            try:
                attempted = True
                fd = self.fs.open(owner, self.nodes[owner].root / rel, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                full_write(self.fs, fd, payload)
                self.fs.fsync(fd)
                to_close, fd = fd, None
                self.fs.close(to_close)
                attempted = False
                self.reporter.count("create.ok")
                # Hints are best effort; browsing is allowed to refresh the namespace.
                other = (owner + 1) % NODES
                deadline = time.monotonic() + 15
                while not self.stop.is_set():
                    try:
                        read_fd = self.fs.open(other, self.nodes[other].root / rel, os.O_RDWR)
                        try:
                            if full_read(self.fs, read_fd, len(payload) + 1) != payload:
                                raise ValueError(f"created content mismatch: {rel}")
                        finally:
                            self.fs.close(read_fd)
                        self.reporter.count("create.visible")
                        break
                    except FileNotFoundError:
                        if not self.stable(range(NODES), before):
                            self.reporter.count("create.visibility_interrupted")
                            break
                        if time.monotonic() >= deadline:
                            raise
                        self.stop.wait(.2)
                # Bound metadata growth without touching unrelated files.
                if sequence > 100:
                    old = self.nodes[owner].root / f"created-{owner}/item-{sequence - 100:06d}"
                    try:
                        self.fs.unlink(owner, old)
                    except FileNotFoundError:
                        pass
            except (OSError, ValueError) as exc:
                self.operation_error("create", exc, range(NODES), before, attempted, rel)
            finally:
                if fd is not None:
                    close_fd(self.fs, fd, self.reporter, expected=not self.stable(range(NODES), before) or self.stop.is_set())
                self.reporter.observe("create", start)

    def probe_fail_closed(self, owner, before, sequence):
        path = self.nodes[owner].root / f"created-{owner}/offline-probe-{sequence:06d}"
        fd = None
        try:
            fd = self.fs.open(owner, path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            # stable() requires online; compare exact snapshots because an
            # offline peer is the condition under test.
            if all(self.nodes[i].snapshot() == before[i] for i in range(NODES)):
                self.reporter.failure("create_fail_closed", "create succeeded with an offline peer", owner=owner)
            else:
                self.reporter.count("create_probe.topology_changed")
        except OSError as exc:
            if all(self.nodes[i].snapshot() == before[i] for i in range(NODES)):
                if exc.errno in (errno.ETIMEDOUT, errno.EHOSTDOWN, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ECONNABORTED, errno.ECONNRESET):
                    self.reporter.count("create.fail_closed")
                else:
                    self.reporter.failure("create_fail_closed", exc, owner=owner)
            else:
                self.reporter.count("create_probe.topology_changed")
        finally:
            if fd is not None:
                close_fd(self.fs, fd, self.reporter, expected=True)
                try:
                    self.fs.unlink(owner, path)
                except OSError:
                    pass

    def metadata(self, owner):
        rng = random.Random(self.args.seed + 4500 + owner)
        opener = (owner + 1) % NODES
        names = [f"metadata-{owner}-a", f"metadata-{owner}-b"]
        expected = f"metadata-owner-{owner}\n".encode()
        generation = 0
        while not self.stop.wait(rng.uniform(.8, 1.2) * self.args.metadata_period):
            before = self.snapshots()
            if not before[owner][0] or not before[opener][0]:
                continue
            fd = None
            attempted = False
            start = time.monotonic()
            try:
                present = [name for name in names if self.fs.exists(owner, self.nodes[owner].root / name)]
                if len(present) != 1:
                    raise ValueError(f"expected one metadata name, got {present}")
                source = present[0]
                dest = names[1] if source == names[0] else names[0]
                deadline = time.monotonic() + 12
                while fd is None:
                    try:
                        fd = self.fs.open(opener, self.nodes[opener].root / source, os.O_RDWR)
                    except FileNotFoundError:
                        if not self.stable((owner, opener), before) or self.stop.is_set() or time.monotonic() >= deadline:
                            raise
                        self.stop.wait(.2)
                mode = 0o640 if generation % 2 == 0 else 0o600
                attempted = True
                self.fs.chmod(owner, self.nodes[owner].root / source, mode)
                attempted = False
                attempted = True
                self.fs.rename(owner, self.nodes[owner].root / source, self.nodes[owner].root / dest)
                attempted = False
                if full_read(self.fs, fd, len(expected)) != expected:
                    raise ValueError(f"open handle did not retain identity after rename: {owner}")
                generation += 1
                self.reporter.count("metadata.rename_and_handle.ok")
                # A hint can be lost; measure eventual visibility without
                # treating the hint itself as a durable delivery guarantee.
                visible_start = time.monotonic()
                deadline = visible_start + 10
                while not self.stop.is_set() and self.stable((owner, opener), before):
                    try:
                        if self.fs.stat_mode(opener, self.nodes[opener].root / dest) & 0o777 == mode:
                            self.reporter.count("metadata.visible")
                            self.reporter.observe("metadata_visibility", visible_start)
                            break
                    except FileNotFoundError:
                        pass
                    if time.monotonic() >= deadline:
                        self.reporter.count("metadata.visibility_timeout")
                        break
                    self.stop.wait(.2)
            except (OSError, ValueError) as exc:
                self.operation_error("metadata", exc, (owner, opener), before, attempted, f"owner={owner}")
            finally:
                if fd is not None:
                    close_fd(self.fs, fd, self.reporter, expected=not self.stable((owner, opener), before) or self.stop.is_set())
                self.reporter.observe("metadata", start)

    def streaming(self, opener):
        rng = random.Random(self.args.seed + 5000 + opener)
        owner = (opener + 1) % NODES
        reader = (opener + 2) % NODES
        cycle = 0
        # Begin during short runs too; offset avoids synchronizing all streams.
        while not self.stop.wait(rng.uniform(.05, .15) * self.args.stream_period if cycle == 0 else rng.uniform(.8, 1.2) * self.args.stream_period):
            cycle += 1
            before = self.snapshots()
            if not all(before[i][0] for i in (opener, owner, reader)):
                continue
            block = hashlib.shake_256(f"{self.args.seed}:{opener}:{cycle}".encode()).digest(BLOCK)
            expected = hashlib.sha256()
            for at in range(0, self.args.stream_bytes, BLOCK):
                expected.update(block[:min(BLOCK, self.args.stream_bytes - at)])
            start = time.monotonic()
            fd = None
            attempted = False
            try:
                with self.stream_locks[owner]:
                    fd = self.fs.open(opener, self.path(opener, owner, "stream"), os.O_RDWR)
                    self.stream_dirty[owner] = True
                    for at in range(0, self.args.stream_bytes, BLOCK):
                        attempted = True
                        full_write(self.fs, fd, block[:min(BLOCK, self.args.stream_bytes - at)], at)
                    self.fs.fsync(fd)
                    to_close, fd = fd, None
                    self.fs.close(to_close)
                    attempted = False
                    fd = self.fs.open(reader, self.path(reader, owner, "stream"), os.O_RDWR)
                    digest = hashlib.sha256()
                    offset = 0
                    while offset < self.args.stream_bytes:
                        data = self.fs.pread(fd, min(BLOCK, self.args.stream_bytes - offset), offset)
                        if not data:
                            raise OSError(errno.EIO, "unexpected end of stream")
                        digest.update(data)
                        offset += len(data)
                    if digest.digest() != expected.digest():
                        raise ValueError(f"stream checksum mismatch owner={owner}")
                    self.stream_dirty[owner] = False
                    self.reporter.count("stream.ok")
                    self.reporter.count("stream.bytes_written", self.args.stream_bytes)
                    self.reporter.count("stream.bytes_read", self.args.stream_bytes)
            except (OSError, ValueError) as exc:
                self.operation_error("stream", exc, (opener, owner, reader), before, attempted, f"owner={owner} cycle={cycle}")
            finally:
                if fd is not None:
                    close_fd(self.fs, fd, self.reporter, expected=not self.stable((opener, owner, reader), before) or self.stop.is_set())
                self.reporter.observe("stream", start)

    def start(self):
        for i in range(NODES):
            for name, fn in (("small_writer", self.small_writer), ("held_readers", self.held_readers),
                             ("append", self.append), ("creation", self.creation), ("metadata", self.metadata),
                             ("streaming", self.streaming)):
                self.spawn(f"{name}-{i}", fn, i)

    def join(self):
        deadline = time.monotonic() + 30
        for thread in self.threads:
            thread.join(timeout=max(0, deadline - time.monotonic()))
        active = [thread.name for thread in self.threads if thread.is_alive()]
        for name in active:
            self.reporter.failure("worker_shutdown", "worker did not stop", worker=name)
        return not active

    def verify(self):
        # No writers are active. Read through a different mount, with writable
        # opens to avoid interpreting stale kernel read-cache pages as a snapshot.
        for owner in range(NODES):
            opener = (owner + 1) % NODES
            try:
                fd = self.fs.open(opener, self.path(opener, owner, "small"), os.O_RDWR)
                try:
                    actual = full_read(self.fs, fd, 4096)
                finally:
                    self.fs.close(fd)
                if len(actual) != 4096:
                    raise ValueError(f"small length {len(actual)}")
                for offset in range(0, 4096, 64):
                    if offset not in self.dirty[owner] and actual[offset:offset+64] != self.small[owner][offset:offset+64]:
                        raise ValueError(f"small data mismatch at {offset}")
                self.reporter.count("final_small_verified")
                if self.dirty[owner]:
                    self.reporter.count("final_small_unknown_regions", len(self.dirty[owner]))
                fd = self.fs.open(opener, self.path(opener, owner, "append"), os.O_RDWR)
                try:
                    data = bytearray()
                    offset = 0
                    while True:
                        part = self.fs.pread(fd, BLOCK, offset)
                        if not part:
                            break
                        data.extend(part)
                        offset += len(part)
                finally:
                    self.fs.close(fd)
                records = collections.Counter(bytes(line) + b"\n" for line in bytes(data).splitlines())
                unexpected = [line.decode(errors="replace").strip() for line in records if line not in self.acknowledged[owner] and line not in self.uncertain_append[owner]]
                missing = [line.decode().strip() for line in self.acknowledged[owner] if records[line] != 1]
                repeated = [line.decode().strip() for line in self.uncertain_append[owner] if records[line] > 1]
                if missing or repeated or unexpected:
                    raise ValueError(f"append mismatch: missing/duplicate acknowledged={missing[:10]} duplicate uncertain={repeated[:10]} unexpected={unexpected[:10]}")
                self.reporter.count("final_append_verified")
                self.reporter.count("final_uncertain_append_present", sum(records[line] == 1 for line in self.uncertain_append[owner]))
                self.reporter.count("final_uncertain_append_absent", sum(records[line] == 0 for line in self.uncertain_append[owner]))
            except (OSError, ValueError) as exc:
                self.reporter.failure("final_verification", exc, owner=owner, opener=opener)
        self.reporter.count("final_uncertain_streams", sum(self.stream_dirty))

def seed_nodes(nodes, stream_bytes, seed):
    for node in nodes:
        node.root.mkdir(parents=True)
        node.state_dir.mkdir(parents=True)
        (node.root / f"created-{node.number}").mkdir()
        (node.root / f"small-{node.number}.dat").write_bytes(bytes([node.number + 1]) * 4096)
        (node.root / f"append-{node.number}.dat").write_bytes(b"")
        (node.root / f"metadata-{node.number}-a").write_text(f"metadata-owner-{node.number}\n")
        block = hashlib.shake_256(f"initial:{seed}:{node.number}".encode()).digest(BLOCK)
        with (node.root / f"stream-{node.number}.dat").open("wb") as output:
            for at in range(0, stream_bytes, BLOCK):
                output.write(block[:min(BLOCK, stream_bytes - at)])


def node_resources(node):
    if node.proc is None or node.proc.poll() is not None:
        return None
    if isinstance(node, ContainerNode):
        try:
            return node.fs.rpc(node.number, "stats")
        except OSError:
            return None
    try:
        base = Path(f"/proc/{node.proc.pid}")
        status = (base / "status").read_text().splitlines()
        rss = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmRSS:"))
        fds = len(list((base / "fd").iterdir()))
        sockets = sum(1 for item in (base / "fd").iterdir() if os.readlink(item).startswith("socket:["))
        return {"pid": node.proc.pid, "rss_bytes": rss, "fds": fds, "sockets": sockets}
    except (FileNotFoundError, ProcessLookupError, PermissionError, StopIteration):
        return None


def host_punkfs_pid(node):
    if node.proc is None or node.proc.poll() is not None:
        return None
    if not isinstance(node, ContainerNode):
        return node.proc.pid
    try:
        result = subprocess.run(["docker", "inspect", "--format", "{{.State.Pid}}", node.container],
                                capture_output=True, text=True, timeout=5, check=True)
        init = int(result.stdout.strip())
        children = Path(f"/proc/{init}/task/{init}/children").read_text().split()
        for child in children:
            if os.readlink(f"/proc/{child}/exe").endswith("/punkfs"):
                return int(child)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
    return None


def pair_tcp_counts(nodes):
    # Counts all established TCP sockets between node processes, including
    # control and namespace RPC; this cannot identify work streams by itself.
    owners = {}
    pids = []
    for node in nodes:
        pid = host_punkfs_pid(node)
        if pid is None:
            continue
        pids.append(pid)
        try:
            for fd in Path(f"/proc/{pid}/fd").iterdir():
                try:
                    target = os.readlink(fd)
                    if target.startswith("socket:["):
                        owners[target[8:-1]] = node.id
                except FileNotFoundError:
                    continue
        except (FileNotFoundError, PermissionError):
            continue
    entries = {}
    for pid in pids:
        try:
            with open(f"/proc/{pid}/net/tcp") as table:
                next(table)
                for line in table:
                    fields = line.split()
                    if len(fields) >= 10 and fields[3] == "01" and fields[9] in owners:
                        entries[(fields[1], fields[2])] = owners[fields[9]]
        except OSError:
            continue
    pairs = collections.Counter()
    for (local, remote), owner in entries.items():
        other = entries.get((remote, local))
        if other is not None and owner < other:
            pairs[f"{owner}--{other}"] += 1
    return dict(pairs)


def tree_size(root):
    total = 0
    for directory, _, names in os.walk(root):
        for name in names:
            try:
                total += (Path(directory) / name).stat().st_size
            except FileNotFoundError:  # A concurrent log rotation or cleanup.
                pass
    return total


def sample_resources(nodes, reporter, args):
    sample = {node.id: data for node in nodes if (data := node_resources(node)) is not None}
    with reporter.lock:
        for name, data in sample.items():
            high = reporter.resources.setdefault(name, {"rss_bytes": 0, "fds": 0, "sockets": 0})
            for key in high:
                high[key] = max(high[key], data[key])
    state_bytes = sum(tree_size(node.state_dir) for node in nodes)
    if args.host:
        # Never traverse a FUSE view from the monitor merely to measure it.
        backing_bytes = NODES * args.stream_bytes + NODES * 100 * 1024
        accounting = "estimate"
    else:
        # Container mounts are private; the host sees the real raw backings.
        backing_bytes = sum(tree_size(node.root) for node in nodes)
        accounting = "logical_size"
    event_bytes = sum(path.stat().st_size for path in args.artifacts.glob("*.json*") if path.is_file())
    test_bytes = state_bytes + backing_bytes + event_bytes + tree_size(args.artifacts / "run")
    free = shutil.disk_usage(args.artifacts).free
    reporter.emit("resources", nodes=sample, pair_established_tcp=pair_tcp_counts(nodes),
                  test_bytes=test_bytes, disk_accounting=accounting, disk_free_bytes=free)
    if test_bytes > args.disk_budget_bytes or free < 1024**3:
        reporter.failure("disk_budget", f"test_bytes={test_bytes}, free={free}, budget={args.disk_budget_bytes}")
        return False
    return True


def summarize_retained_logs(nodes, reporter):
    # Node logs rotate, so these counts cover retained files only; they are
    # diagnostics, not an assertion that no earlier event was lost.
    interesting = {"hint queue unavailable", "modification batch full", "receipt observation full",
                   "hint not admitted", "catalog refresh queue full", "catalog hint reconciliation failed",
                   "notification delivery failed"}
    counts = collections.Counter()
    for node in nodes:
        for path in node.state_dir.glob("node-*.jsonl*"):
            try:
                with path.open() as source:
                    for line in source:
                        try:
                            event = json.loads(line)
                        except json.JSONDecodeError:
                            counts["malformed_log_lines"] += 1
                            continue
                        if event.get("component") == "telemetry.dropped":
                            counts["telemetry.dropped"] += 1
                        message = event.get("message")
                        if message in interesting:
                            counts[message] += 1
            except OSError as exc:
                reporter.failure("read_node_log", exc, path=str(path))
    reporter.emit("retained_log_counts", counts=dict(counts))
    with reporter.lock:
        reporter.counts.update({"retained_log." + k: v for k, v in counts.items()})


def expected_enrolled(nodes, node):
    return {peer.id for peer in nodes if peer is not node and peer.snapshot()[0]}


def start_node(node, nodes, args, reporter, stop):
    node.start(args.binary, [n.port for n in nodes], reporter, stop)
    expected = expected_enrolled(nodes, node)
    if not wait_until(lambda: expected.issubset(node.enrolled()), 20, stop):
        raise RuntimeError(f"{node.id} failed enrollment: expected {expected}, got {node.enrolled()}")
    node.transition(True)
    reporter.emit("node_online", node=node.id, epoch=node.snapshot()[1], peers=sorted(expected))


def monitor(nodes, args, reporter, stop, workload_start):
    rngs = [random.Random(args.seed + 6000 + i) for i in range(NODES)]
    # Initial offsets are staggered while preserving per-node jitter.
    first_step = (args.first_max - args.first_min) / NODES
    next_down = [workload_start + args.first_min + i * first_step + rngs[i].uniform(0, first_step)
                 for i in range(NODES)]
    up_at = [None] * NODES
    last_sample = 0
    next_cycle = workload_start + args.cycle_secs
    next_checkpoint = workload_start + args.sample_secs
    deadline = workload_start + args.duration_secs
    while not stop.is_set() and time.monotonic() < deadline:
        now = time.monotonic()
        for node in nodes:
            if node.snapshot()[0] and node.proc and node.proc.poll() is not None:
                reporter.failure("unexpected_process_exit", f"exit {node.proc.returncode}", node=node.id)
                stop.set()
                break
        if stop.is_set():
            break
        for i, node in enumerate(nodes):
            if up_at[i] is not None and now >= up_at[i]:
                try:
                    start_node(node, nodes, args, reporter, stop)
                except Exception as exc:
                    reporter.failure("restart", exc, node=node.id)
                    stop.set()
                    break
                reporter.count("outage.completed")
                up_at[i] = None
                next_down[i] = time.monotonic() + rngs[i].uniform(args.interval_min, args.interval_max)
        if stop.is_set():
            break
        for i, node in enumerate(nodes):
            if up_at[i] is None and now >= next_down[i]:
                if sum(at is not None for at in up_at) >= 2:
                    # Delay, rather than drop, this node's scheduled outage.
                    continue
                outage = rngs[i].uniform(args.outage_min, args.outage_max)
                if now + outage > deadline:
                    # Do not begin an outage we cannot complete within the run.
                    next_down[i] = deadline + 1
                    continue
                reporter.emit("outage_begin", node=node.id, planned_seconds=duration(outage))
                node.stop(reporter, crash=True)
                up_at[i] = time.monotonic() + outage
                reporter.count("outage.started")
        now = time.monotonic()
        if now >= next_checkpoint:
            if not sample_resources(nodes, reporter, args):
                stop.set()
            reporter.report()
            next_checkpoint = now + args.sample_secs
        if now >= next_cycle:
            reporter.emit("cycle_complete", cycle=int((now - workload_start) // args.cycle_secs))
            reporter.report()
            next_cycle += args.cycle_secs
        stop.wait(.1)
    # Return all intentionally offline nodes before quiescent final verification.
    if not stop.is_set():
        if args.duration_secs >= args.cycle_secs and next_cycle <= deadline:
            reporter.emit("cycle_complete", cycle=int(args.duration_secs // args.cycle_secs))
            reporter.report()
        for i, node in enumerate(nodes):
            if up_at[i] is not None:
                stop.wait(max(0.0, up_at[i] - time.monotonic()))
                try:
                    start_node(node, nodes, args, reporter, stop)
                    reporter.count("outage.completed")
                except Exception as exc:
                    reporter.failure("final_restart", exc, node=node.id)
                    stop.set()
                    break


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/punkfs")
    parser.add_argument("--host", action="store_true", help="run directly on the host instead of containers")
    parser.add_argument("--image", default="python:3.12-slim", help="already-present Docker image; never pulled")
    parser.add_argument("--artifacts", type=Path, help="new empty artifact directory (default .docs/soak/<timestamp>-<seed>)")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--short", action="store_true", help="90s accelerated run with 4 MiB streams")
    parser.add_argument("--keep-data", action="store_true", help="retain backing data even on success")
    parser.add_argument("--duration-secs", type=float)
    parser.add_argument("--cycle-secs", type=float)
    parser.add_argument("--stream-bytes", type=int)
    parser.add_argument("--create-period", type=float)
    parser.add_argument("--stream-period", type=float)
    parser.add_argument("--metadata-period", type=float)
    parser.add_argument("--disk-budget-gib", type=float, default=4)
    args = parser.parse_args()
    args.seed = args.seed if args.seed is not None else random.SystemRandom().randrange(1 << 63)
    args.binary = args.binary.resolve()
    args.duration_secs = args.duration_secs or (90 if args.short else 6 * 3600)
    args.cycle_secs = args.cycle_secs or (15 if args.short else 3600)
    args.stream_bytes = args.stream_bytes or (4 * 1024 * 1024 if args.short else 64 * 1024 * 1024)
    args.create_period = args.create_period or (8 if args.short else 60)
    args.stream_period = args.stream_period or (20 if args.short else 12 * 60)
    args.metadata_period = args.metadata_period or (10 if args.short else 90)
    args.sample_secs = 5 if args.short else 30
    args.first_min, args.first_max = (5, 35) if args.short else (5 * 60, 45 * 60)
    args.interval_min, args.interval_max = (20, 35) if args.short else (45 * 60, 75 * 60)
    args.outage_min, args.outage_max = (2, 5) if args.short else (60, 5 * 60)
    args.disk_budget_bytes = int(args.disk_budget_gib * 1024**3)
    if args.disk_budget_bytes <= 0:
        parser.error("disk budget must be positive")
    if args.duration_secs <= 0 or args.cycle_secs <= 0 or args.stream_bytes <= 0 or args.create_period <= 0 or args.stream_period <= 0 or args.metadata_period <= 0:
        parser.error("duration, cycle, stream size and periods must be positive")
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error(f"binary not executable: {args.binary}; build with cargo build --release --locked --offline")
    if not Path("/dev/fuse").exists() or not shutil.which("fusermount3"):
        parser.error("requires /dev/fuse and fusermount3")
    if not args.host:
        if not shutil.which("docker"):
            parser.error("requires Docker (or use --host)")
        result = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", args.image], capture_output=True, text=True)
        if result.returncode != 0:
            parser.error(f"Docker image {args.image!r} not available locally; no automatic pull")
        args.image_name, args.image = args.image, result.stdout.strip()
    if args.artifacts is None:
        args.artifacts = ROOT / ".docs/soak" / (time.strftime("%Y%m%d-%H%M%S") + f"-{args.seed}")
    args.artifacts = args.artifacts.resolve()
    return args


def main():
    args = parse_args()
    args.artifacts.mkdir(parents=True, exist_ok=False)
    # At most five seed streams plus five concurrent writes, catalog and logs.
    minimum_free = max(1024**3, args.stream_bytes * NODES * 3 + 512 * 1024**2)
    free = shutil.disk_usage(args.artifacts).free
    if NODES * args.stream_bytes + 512 * 1024**2 > args.disk_budget_bytes:
        raise RuntimeError("disk budget too small for seeded streams and state")
    if free < minimum_free:
        raise RuntimeError(f"insufficient disk space: need {minimum_free} bytes, have {free}")
    # Freeze executables for the whole run: a subsequent Cargo build or edit
    # must not silently change a restarted node's binary or agent.
    frozen = args.artifacts / "run"
    frozen.mkdir()
    original_binary = args.binary
    args.binary = frozen / "punkfs"
    shutil.copy2(original_binary, args.binary)
    args.agent_script = frozen / "agent.py"
    shutil.copy2(ROOT / "scripts/soak_agent.py", args.agent_script)
    shutil.copy2(ROOT / "scripts/soak.py", frozen / "controller.py")
    def digest(path):
        with path.open("rb") as source:
            return hashlib.file_digest(source, "sha256").hexdigest()
    hashes = {"punkfs": digest(args.binary), "agent": digest(args.agent_script), "controller": digest(frozen / "controller.py")}
    reporter = Reporter(args.artifacts, args.seed)
    stop = threading.Event()
    ports = reserve_ports()
    network = None if args.host else f"punkfs-soak-{uuid.uuid4().hex[:12]}"
    token = uuid.uuid4().hex
    passwd = args.artifacts / "passwd"
    passwd.write_text(f"root:x:0:0:root:/root:/bin/sh\nsoak:x:{os.getuid()}:{os.getgid()}:soak:/tmp:/bin/sh\n")
    if args.host:
        nodes = [Node(i, ports[i], args.artifacts / "backing" / f"node-{i}", args.artifacts / f"node-{i}") for i in range(NODES)]
        fs = HostFS()
    else:
        nodes = [ContainerNode(i, ports[i], args.artifacts / "backing" / f"node-{i}", args.artifacts / f"node-{i}", args, network, token, passwd) for i in range(NODES)]
        fs = ContainerFS(nodes, ports, token)
        for node in nodes:
            node.fs = fs
    network_created = False
    workload = None
    interrupted = False
    def interrupt(signum, _frame):
        nonlocal interrupted
        interrupted = True
        stop.set()
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    reporter.emit("start", seed=args.seed, binary=str(args.binary), duration_s=args.duration_secs,
                  cycle_s=args.cycle_secs, stream_bytes=args.stream_bytes, ports=ports,
                  artifact_dir=str(args.artifacts), short=args.short,
                  runtime="host" if args.host else "docker", network=network, binary_hashes=hashes,
                  image=None if args.host else args.image, image_name=None if args.host else args.image_name)
    try:
        if network is not None:
            result = subprocess.run(["docker", "network", "create", "--label", f"io.punkfs.soak={network}", network], capture_output=True, text=True, timeout=30)
            if result.returncode != 0:
                raise RuntimeError(f"cannot create test network: {result.stderr.strip()}")
            network_created = True
        seed_nodes(nodes, args.stream_bytes, args.seed)
        # Nodes are mounted first; then wait for every peer enrollment.
        for node in nodes:
            node.start(args.binary, ports, reporter, stop)
            node.transition(True)
        for node in nodes:
            expected = expected_enrolled(nodes, node)
            if not wait_until(lambda n=node, e=expected: e.issubset(n.enrolled()), 25, stop):
                raise RuntimeError(f"initial mesh incomplete: {node.id}, expected {expected}, got {node.enrolled()}")
        reporter.emit("mesh_ready", nodes=[n.id for n in nodes])
        workload = Workload(nodes, args, reporter, stop, fs)
        workload.start()
        started = time.monotonic()
        monitor(nodes, args, reporter, stop, started)
        stop.set()
        joined = workload.join()
        if joined and not interrupted and all(node.snapshot()[0] for node in nodes):
            workload.verify()
    except Exception as exc:
        reporter.failure("harness", exc, traceback=traceback.format_exc())
        stop.set()
        if workload is not None:
            workload.join()
    finally:
        for node in nodes:
            try:
                node.stop(reporter)
            except Exception as exc:
                reporter.failure("cleanup", exc, node=node.id)
        summarize_retained_logs(nodes, reporter)
        if network_created:
            result = subprocess.run(["docker", "network", "rm", network], capture_output=True, text=True, timeout=30)
            if result.returncode != 0:
                reporter.failure("network_cleanup", result.stderr.strip(), network=network)
        report = reporter.report(final=True)
        if not args.keep_data and not interrupted and not report["failures"] and report["counts"].get("uncertain_mutations", 0) == 0:
            if any(is_mounted(node.root) for node in nodes):
                reporter.failure("cleanup", "refusing to remove data while mounted")
            else:
                shutil.rmtree(args.artifacts / "backing")
        report = reporter.report(final=True)
        reporter.emit("finished", failures=report["counts"].get("unexpected_failures", 0),
                      uncertain_mutations=report["counts"].get("uncertain_mutations", 0),
                      interrupted=interrupted, report=str(args.artifacts / "report.json"))
        reporter.output.close()
    if interrupted:
        return 130
    if report["counts"].get("unexpected_failures", 0):
        return 1
    return 2 if report["counts"].get("uncertain_mutations", 0) else 0


if __name__ == "__main__":
    sys.exit(main())
