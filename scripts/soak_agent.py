#!/usr/bin/env python3
"""Private per-container filesystem agent for scripts/soak.py, not a public API."""
import argparse
import base64
import errno
import json
import os
import signal
import socketserver
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

ROOT = Path("/data/root")
handles = {}
handles_lock = threading.Lock()
stop = threading.Event()


def logical(path):
    path = Path(path)
    if path.is_absolute() or ".." in path.parts:
        raise OSError(errno.EINVAL, "invalid test path")
    return ROOT / path


def fd_for(token):
    with handles_lock:
        fd = handles.get(token)
    if fd is None:
        raise OSError(errno.EBADF, "unknown handle")
    return fd


def stats(pid):
    proc = Path(f"/proc/{pid}")
    lines = (proc / "status").read_text().splitlines()
    rss = next(int(line.split()[1]) * 1024 for line in lines if line.startswith("VmRSS:"))
    entries = list((proc / "fd").iterdir())
    sockets = 0
    for entry in entries:
        try:
            sockets += os.readlink(entry).startswith("socket:[")
        except FileNotFoundError:
            pass
    return {"pid": pid, "rss_bytes": rss, "fds": len(entries), "sockets": sockets}


def dispatch(request, punkfs, owned):
    op = request["op"]
    if op == "ping":
        if punkfs.poll() is not None:
            raise OSError(errno.EHOSTDOWN, f"punkfs exited {punkfs.returncode}")
        return {"ready": True}
    if op == "stats":
        return stats(punkfs.pid)
    if op == "open":
        fd = os.open(logical(request["path"]), request["flags"], request.get("mode", 0o600))
        token = uuid.uuid4().hex
        with handles_lock:
            handles[token] = fd
            owned.add(token)
        return token
    if op == "close":
        with handles_lock:
            fd = handles.pop(request["fd"], None)
            owned.discard(request["fd"])
        if fd is None:
            raise OSError(errno.EBADF, "unknown handle")
        os.close(fd)
        return None
    if op == "pread":
        return base64.b64encode(os.pread(fd_for(request["fd"]), request["size"], request["offset"])).decode("ascii")
    if op in ("write", "pwrite"):
        data = base64.b64decode(request["data"], validate=True)
        fd = fd_for(request["fd"])
        return os.write(fd, data) if op == "write" else os.pwrite(fd, data, request["offset"])
    if op == "fsync":
        os.fsync(fd_for(request["fd"]))
        return None
    if op == "stat":
        result = os.stat(logical(request["path"]))
        return {"mode": result.st_mode, "size": result.st_size}
    if op == "chmod":
        os.chmod(logical(request["path"]), request["mode"])
        return None
    if op == "rename":
        os.rename(logical(request["path"]), logical(request["dest"]))
        return None
    if op == "unlink":
        os.unlink(logical(request["path"]))
        return None
    raise OSError(errno.EINVAL, "unknown test operation")


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        owned = set()
        try:
            while not stop.is_set():
                line = self.rfile.readline(2 * 1024 * 1024)
                if not line:
                    return
                try:
                    request = json.loads(line)
                    if request.get("token") != self.server.token:
                        raise OSError(errno.EACCES, "invalid token")
                    result = {"ok": dispatch(request, self.server.punkfs, owned)}
                except OSError as exc:
                    result = {"errno": exc.errno or errno.EIO, "error": str(exc)}
                except (ValueError, KeyError, TypeError) as exc:
                    result = {"errno": errno.EINVAL, "error": str(exc)}
                try:
                    self.wfile.write(json.dumps(result, separators=(",", ":")).encode() + b"\n")
                except OSError:
                    return
        finally:
            # A lost controller response must not leave a test-agent fd open
            # forever. Closing is not a replay of the uncertain operation.
            with handles_lock:
                remaining = [fd for token in owned if (fd := handles.pop(token, None)) is not None]
            for fd in remaining:
                try:
                    os.close(fd)
                except OSError:
                    pass


def mounted():
    with open("/proc/self/mountinfo") as mounts:
        return any(line.split()[4] == str(ROOT) for line in mounts)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--node", type=int, required=True)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--token", required=True)
    args = parser.parse_args()
    node = f"soak-{args.node}"
    command = ["/usr/local/bin/punkfs", str(ROOT), node, "--listen", "0.0.0.0:36001",
               "--db-path", "/state/catalog.redb"]
    command += [f"soak-{i}=http://soak-{i}:36001" for i in range(5) if i != args.node]
    env = os.environ.copy()
    env.update(PUNKFS_LOG_DESTINATION="file", PUNKFS_LOG_LEVEL="info", PUNKFS_LOG_FILE=f"/state/node-{args.start}.jsonl")
    punkfs = subprocess.Popen(command, env=env)
    def interrupt(_signal, _frame):
        stop.set()
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    end = time.monotonic() + 20
    while not mounted():
        if punkfs.poll() is not None:
            print(f"punkfs exited at startup: {punkfs.returncode}", file=sys.stderr, flush=True)
            return 1
        if stop.is_set() or time.monotonic() >= end:
            punkfs.kill()
            punkfs.wait()
            print("punkfs did not mount", file=sys.stderr, flush=True)
            return 1
        stop.wait(.05)
    server = Server(("0.0.0.0", 19090), Handler)
    server.token = args.token
    server.punkfs = punkfs
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    print(f"agent ready: {node} child={punkfs.pid}", flush=True)
    while not stop.wait(.2):
        if punkfs.poll() is not None:
            print(f"punkfs exited unexpectedly: {punkfs.returncode}", file=sys.stderr, flush=True)
            stop.set()
            break
    server.shutdown()
    server.server_close()
    with handles_lock:
        opened = list(handles.values())
        handles.clear()
    for fd in opened:
        try:
            os.close(fd)
        except OSError:
            pass
    if punkfs.poll() is None:
        punkfs.terminate()
        try:
            punkfs.wait(timeout=12)
        except subprocess.TimeoutExpired:
            punkfs.kill()
            punkfs.wait()
            print("punkfs shutdown timed out", file=sys.stderr, flush=True)
            return 1
    return 0 if punkfs.returncode == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
