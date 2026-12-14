# Copyright 2026 New Relic Corporation. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Run in an isolated CI network namespace with a loopback mock collector."""
import concurrent.futures
import gzip
import http.server
import json
import os
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

API = "http://127.0.0.1:18083/v1/metrics/latest"
TYPES = {"SystemSample", "StorageSample", "NetworkSample"}


class Collector(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        self.do_HEAD()
        self.wfile.write(b"{}")

    def do_POST(self):
        received = time.time()
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if "/events/bulk" in self.path:
            if self.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            for batch in json.loads(body):
                for event in batch["Events"]:
                    if event.get("eventType") in TYPES:
                        self.server.events.append((received, event))
        self.do_GET()


def usage(pid):
    root = Path(f"/proc/{pid}")
    stat = (root / "stat").read_text().split()
    cpu = sum(map(int, stat[13:15])) / os.sysconf("SC_CLK_TCK")
    rss = int(stat[23]) * os.sysconf("SC_PAGE_SIZE") / 1024
    io = dict(row.split(": ") for row in (root / "io").read_text().splitlines())
    return cpu, rss, int(io["write_bytes"])


def read_api():
    with urllib.request.urlopen(API, timeout=2) as response:
        return json.load(response)


def disconnect(_):
    with socket.create_connection(("127.0.0.1", 18083), timeout=4) as sock:
        sock.sendall(b"GET /v1/metrics/latest HTTP/1.1\r\nHost: localhost\r\n\r\n")


def verify(snapshot, events):
    assert set(snapshot) == TYPES, list(snapshot)
    for kind, group in snapshot.items():
        assert group
        for key, sample in group.items():
            assert not sample["stale"] and sample["metrics"]
            matching = [e for _, e in events if e["eventType"] == kind
                        and e["timestamp"] == sample["timestamp"]
                        and (e.get("mountPoint") or e.get("interfaceName") or "host") == key]
            assert any(sample["metrics"].items() <= e.items() for e in matching), (kind, key)
    print("Matched cloud samples", {k: len(v) for k, v in snapshot.items()})


def trial(root, server, mode):
    url = f"http://127.0.0.1:{server.server_port}"
    cfg = dict(license_key="x" * 40, collector_url=url, identity_url=url,
               command_channel_url=url, connect_enabled=False, register_enabled=False,
               agent_dir=str(root), pid_file=str(root / "agent.pid"), log_file="",
               disable_all_plugins=True, disable_cloud_metadata=True,
               metrics_process_sample_rate=-1, metrics_storage_sample_rate=5,
               metrics_system_sample_rate=5, metrics_network_sample_rate=10)
    if mode != "off":
        cfg["local_metrics_enabled"] = True
    config = root / "config.yml"
    config.write_text(json.dumps(cfg))
    server.events = []
    with (root / "agent.log").open("w") as log:
        proc = subprocess.Popen([sys.argv[1], "-config", str(config)], stdout=log, stderr=log)
        try:
            for _ in range(80):
                assert proc.poll() is None, proc.returncode
                if mode != "off":
                    try:
                        assert read_api() == {}, "cache survived restart"
                        break
                    except OSError:
                        pass
                elif server.events:
                    break
                time.sleep(0.2)
            if mode == "restart":
                time.sleep(7)
                assert read_api()["SystemSample"]["host"]["metrics"]
                print("Restart passed")
                return
            if mode == "off":
                with socket.socket() as sock:
                    assert sock.connect_ex(("127.0.0.1", 18083)) != 0
            while not server.events:
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("no cloud events")
                time.sleep(0.2)
            time.sleep(1)
            start = time.monotonic()
            cpu, _, disk = usage(proc.pid)
            rss = []
            for _ in range(40):
                time.sleep(0.5)
                rss.append(usage(proc.pid)[1])
                if mode == "on":
                    snapshot = read_api()
            end_cpu, _, end_disk = usage(proc.pid)
            elapsed = time.monotonic() - start
            events = server.events.copy()
            latency = [1000 * (t-e["timestamp"]) for t, e in events if e["eventType"] == "SystemSample"]
            print(mode, "seconds %.2f CPU %.3f%% mean RSS %.0f KiB writes %d B mean SystemSample delay %.1f ms n=%d" %
                  (elapsed, 100*(end_cpu-cpu)/elapsed, statistics.mean(rss), end_disk-disk,
                   statistics.mean(latency), len(latency)))
            assert {e["eventType"] for _, e in events} == TYPES
            if mode == "on":
                time.sleep(2)
                verify(snapshot, server.events)
                with concurrent.futures.ThreadPoolExecutor(24) as pool:
                    list(pool.map(disconnect, range(300)))
                time.sleep(0.2)
                assert read_api()
                count = len(server.events)
                time.sleep(7)
                assert len(server.events) > count
                print("Disconnect storm passed")
        except Exception:
            print((root / "agent.log").read_text()[-3500:])
            raise
        finally:
            proc.terminate()
            proc.wait(timeout=15)


with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Collector) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for mode in ("off", "on", "restart"):
        deadline = time.monotonic() + 35
        trial(Path(directory), server, mode)
    server.shutdown()
