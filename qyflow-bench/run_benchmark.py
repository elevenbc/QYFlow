#!/usr/bin/env python3
"""Run the live QYFlow suite with Python 3.11+, Java, mysql and redis-server."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import platform
import re
import select
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode


ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"
TERMINAL = {"run_end", "run_error", "run_cancelled"}
USAGE = {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20}
MOCK_OUTPUT = "QYFlow benchmark response"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def progress(message):
    print(message, flush=True)


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def executable(name, preferred=None):
    path = preferred or shutil.which(name)
    if not path or not Path(path).is_file():
        raise FileNotFoundError(f"Cannot find {name}: {path or 'not on PATH'}")
    return str(Path(path).resolve())


def capture(command, **options):
    return subprocess.check_output(command, encoding="utf-8", errors="replace",
                                   stderr=subprocess.STDOUT, timeout=20, **options).strip()


class Mysql:
    def __init__(self, args):
        self.name = args.test_db
        require(re.fullmatch(r"[A-Za-z0-9_]{1,64}", self.name), "Invalid database identifier")
        self.command = [executable("mysql"), "--no-defaults", "--protocol=TCP",
                        "--batch", "--skip-column-names", "--default-character-set=utf8mb4",
                        "--connect-timeout=5", "--host", args.mysql_host, "--port",
                        str(args.mysql_port), "--user", args.mysql_user]
        self.env = {**os.environ, "MYSQL_PWD": args.mysql_password}

    def query(self, sql, use_db=True):
        command = self.command + ([self.name] if use_db else [])
        try:
            return capture(command, input=sql, env=self.env)
        except subprocess.CalledProcessError as exc:
            detail = exc.output
            if self.env["MYSQL_PWD"]:
                detail = detail.replace(self.env["MYSQL_PWD"], "[redacted]")
            raise RuntimeError(f"MySQL command failed: {detail}") from None

    @contextmanager
    def database(self, keep):
        version = self.query("SELECT VERSION()", use_db=False)
        require(re.match(r"8\.[04]\.", version), f"Expected MySQL 8.0 or 8.4, found {version}")
        # A pre-existing database is never adopted or deleted.
        self.query(f"CREATE DATABASE `{self.name}` CHARACTER SET utf8mb4", use_db=False)
        try:
            yield version
        finally:
            if not keep:
                self.query(f"DROP DATABASE `{self.name}`", use_db=False)
                require(self.query(f"SELECT COUNT(*) FROM information_schema.schemata "
                                   f"WHERE schema_name = '{self.name}'", use_db=False) == "0",
                        "Benchmark database still exists after DROP")
                progress(f"Dropped MySQL database {self.name}")


def stop_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=8)


def tcp_ready(port):
    try:
        with socket.create_connection((HOST, port), timeout=0.3):
            return True
    except OSError:
        return False


def wait_for(label, probe, process=None, log=None, timeout=45):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            break
        try:
            value = probe()
            if value:
                return value
        except (OSError, RuntimeError) as exc:
            last_error = exc
        time.sleep(0.1)
    tail = log.read_text(encoding="utf-8", errors="replace")[-3500:] if log else ""
    raise RuntimeError(f"{label} did not become ready ({last_error or 'no response'})\n{tail}")


class Redis:
    def __init__(self, port):
        self.port = port

    def command(self, *words):
        request = [f"*{len(words)}\r\n".encode()]
        for word in words:
            encoded = word.encode()
            request.extend((f"${len(encoded)}\r\n".encode(), encoded, b"\r\n"))
        with socket.create_connection((HOST, self.port), timeout=2) as connection:
            connection.sendall(b"".join(request))
            with connection.makefile("rb") as response:
                line = response.readline()
                kind, value = line[:1], line[1:].rstrip(b"\r\n")
                if kind == b"+":
                    return value.decode()
                if kind == b":":
                    return int(value)
                if kind == b"$":
                    length = int(value)
                    return response.read(length).decode() if length >= 0 else None
                raise RuntimeError(f"Redis {words[0]} failed: {line!r}")

    def identity(self):
        if self.command("PING") != "PONG":
            return None
        info = dict(line.split(":", 1) for line in
                    self.command("INFO", "server").splitlines() if ":" in line)
        return (info["run_id"], info["redis_version"])

    @contextmanager
    def server(self, binary, directory):
        log = directory / "redis.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [binary, "--bind", HOST, "--port", str(self.port), "--dir", ".",
                 "--save", "", "--appendonly", "no"], cwd=directory,
                stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
        identity = None
        try:
            identity = wait_for("isolated Redis", self.identity, process, log)
            run_id, version = identity
            require(re.fullmatch(r"[a-f0-9]{40}", run_id) and self.identity() == identity
                    and process.poll() is None, "Redis PING/run_id verification failed")
            require(tuple(map(int, version.split(".")[:3])) >= (6, 2, 6),
                    f"Expected Redis 6.2.6+, found {version}")
            yield version
        finally:
            try:
                # MSYS2 reports a virtual process_id. Redis identity uses the run_id.
                if identity and process.poll() is None and self.identity() == identity:
                    try:
                        self.command("SHUTDOWN", "NOSAVE")
                    except (OSError, RuntimeError):
                        pass  # Redis closes the socket without a RESP reply on shutdown.
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        pass
            finally:
                stop_process(process)
            require(not tcp_ready(self.port), "Redis benchmark listener still running")
            progress("Stopped isolated Redis")


class MockUpstream(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self):
        super().__init__((HOST, 0), MockHandler)
        self.lock = threading.Lock()
        self.first_token = threading.Event()
        self.active = 0
        self.configure(0, 0)

    def configure(self, ttft_ms, stream_ms):
        with self.lock:
            require(self.active == 0, "Previous upstream phase is still active")
            self.ttft_ms, self.stream_ms = ttft_ms, stream_ms
            self.first_token.clear()
            self.peak_concurrency = 0
            self.calls = Counter()
            self.completed = 0
            self.disconnect_ms = []

    def snapshot(self):
        with self.lock:
            return {"active": self.active, "peak_concurrency": self.peak_concurrency,
                    "total_calls": sum(self.calls.values()), "calls_by_request": dict(self.calls),
                    "completed": self.completed, "disconnect_ms": self.disconnect_ms.copy()}


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def frame(self, value):
        payload = value.encode() if isinstance(value, str) else json_bytes(value)
        self.wfile.write(b"data: " + payload + b"\n\n")
        self.wfile.flush()

    def wait_until(self, deadline):
        # A readable socket with EOF indicates a client abort, even between chunks.
        while (remaining := deadline - time.perf_counter()) > 0:
            readable, _, _ = select.select([self.connection], [], [], remaining)
            if readable:
                if not self.connection.recv(1, socket.MSG_PEEK):
                    raise ConnectionResetError("upstream client closed")
                raise ConnectionError("unexpected input during SSE")

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        match = re.search(r"QYFLOW_REQUEST=([a-z0-9-]+)", body["messages"][-1]["content"])
        if not body.get("stream") or not match:
            self.send_error(400, "Expected a streaming benchmark request")
            return
        self.close_connection = True
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        upstream = self.server
        with upstream.lock:
            started = time.perf_counter()
            upstream.active += 1
            upstream.peak_concurrency = max(upstream.peak_concurrency, upstream.active)
            upstream.calls[match[1]] += 1
            ttft, stream = upstream.ttft_ms / 1000, upstream.stream_ms / 1000
        completed = False
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            first = started + ttft
            chunks = (MOCK_OUTPUT[:6], MOCK_OUTPUT[6:14], MOCK_OUTPUT[14:])
            for index, chunk in enumerate(chunks):
                self.wait_until(first + stream * index / (len(chunks) - 1))
                self.frame({"choices": [{"delta": {"content": chunk}}]})
                upstream.first_token.set()
            self.frame({"choices": [], "usage": USAGE})
            with upstream.lock:
                # Publish completion under the same lock as arrivals.
                self.frame("[DONE]")
                upstream.active -= 1
                upstream.completed += 1
                completed = True
        except OSError:
            with upstream.lock:
                upstream.disconnect_ms.append((time.perf_counter() - started) * 1000)
        finally:
            if not completed:
                with upstream.lock:
                    upstream.active -= 1


@contextmanager
def mock_server():
    with MockUpstream() as upstream:
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        try:
            yield upstream
        finally:
            upstream.shutdown()
            thread.join()


def request_json(port, path, body=None, method=None):
    with closing(HTTPConnection(HOST, port, timeout=10)) as connection:
        connection.request(method or ("GET" if body is None else "POST"), path,
                           None if body is None else json_bytes(body),
                           {"Content-Type": "application/json"})
        response = connection.getresponse()
        data = response.read()
        if response.status != 200:
            raise RuntimeError(f"{port} {path}: HTTP {response.status}: {data[:600]!r}")
        return json.loads(data)


def sse_frames(response):
    data = []
    for line in response:
        line = line.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            data.append(line[5:].lstrip(b" "))
        elif not line and data:
            yield json.loads(b"\n".join(data))
            data.clear()


def run_workflow(port, body, on_token=None, inspect_events=False):
    started = time.perf_counter()
    with closing(HTTPConnection(HOST, port, timeout=30)) as connection:
        connection.request("POST", "/api/v1/runs/stream", json_bytes(body),
                           {"Content-Type": "application/json", "Accept": "text/event-stream"})
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Run HTTP {response.status}: {response.read(600)!r}")
        run_id = response.getheader("X-Run-Id")
        require(run_id and response.getheader("Content-Type", "").startswith("text/event-stream"),
                "Expected SSE and X-Run-Id")
        counts = Counter()
        terminal = None
        for frame in sse_frames(response):
            if on_token and frame["type"] == "node_token":
                on_token(run_id)
            if inspect_events:
                counts[frame["type"], frame["nodeId"]] += 1
            if frame["type"] in TERMINAL:
                require(terminal is None, f"{run_id} emitted multiple terminal frames")
                terminal = frame
                latency_ms = (time.perf_counter() - started) * 1000
        require(terminal and terminal["runId"] == run_id and "summary" in terminal["payload"],
                f"Missing terminal summary for {run_id}: {terminal}")
        return {"port": port, "latency_ms": latency_ms, "events": counts,
                "summary": terminal["payload"]["summary"],
                "error_code": terminal["payload"].get("errorCode")}


def load(ports, concurrency, count, request_for, inspect_events=False):
    # Workers keep a fixed target in dual-instance runs, with an even request split.
    gate = threading.Barrier(concurrency + 1, timeout=15)
    jobs = [request_for(index) for index in range(count)]

    def worker(lane):
        gate.wait()
        return [run_workflow(ports[index % len(ports)], jobs[index], inspect_events=inspect_events)
                for index in range(lane, count, concurrency)]

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, lane) for lane in range(concurrency)]
        started = time.perf_counter()
        gate.wait()
        runs = [run for future in futures for run in future.result()]
        wall = time.perf_counter() - started
    # Restore request index order for comparison with upstream request markers.
    return runs_by_index(runs, concurrency, count), wall


def runs_by_index(runs, concurrency, count):
    order = [index for lane in range(concurrency) for index in range(lane, count, concurrency)]
    return [run for _, run in sorted(zip(order, runs))]


def timings(runs, wall):
    ordered = sorted(run["latency_ms"] for run in runs)
    return {"requests": len(runs), "wall_s": wall, "qps": len(runs) / wall,
            **{f"p{p}_ms": ordered[math.ceil(len(runs) * p / 100) - 1] for p in (50, 95, 99)}}


class Engines:
    def __init__(self, args, upstream, java, workdir):
        self.args = args
        self.upstream = upstream
        self.java = java
        self.workdir = workdir
        self.ports = (args.port_a, args.port_b)
        self.processes = {}

    def start(self, port, mode):
        enabled, l1, l2 = CACHE_MODES[mode]
        log = self.workdir / f"engine-{port}.log"
        env = {**os.environ, "MYSQL_HOST": self.args.mysql_host, "MYSQL_PORT": str(self.args.mysql_port),
               "MYSQL_USER": self.args.mysql_user, "MYSQL_PASSWORD": self.args.mysql_password,
               "MYSQL_DB": self.args.test_db}
        properties = {
            "server.address": HOST, "server.port": port, "spring.profiles.active": "default",
            "spring.main.banner-mode": "off", "spring.sql.init.continue-on-error": "false",
            "spring.data.redis.host": HOST, "spring.data.redis.port": self.args.redis_port,
            "spring.data.redis.database": 0, "qyflow.redis.enabled": "true",
            "qyflow.admission.mode": "redis", "qyflow.admission.default-pool-limit": 4,
            "qyflow.admission.default-tenant-limit": 4, "qyflow.admission.pool-limits.research": 32,
            "qyflow.admission.wait-timeout-ms": 0, "qyflow.cache.enabled": enabled,
            "qyflow.cache.l1-enabled": l1, "qyflow.cache.l2-enabled": l2,
            "qyflow.cache.l1-ttl-seconds": 600, "qyflow.cache.ttl-jitter-ratio": 0,
            "qyflow.engine.run-threads": 20, "qyflow.engine.writer-threads": 20,
            "qyflow.engine.node-threads": 40, "qyflow.engine.timed-threads": 40,
            "qyflow.engine.model-endpoint": f"http://{HOST}:{self.upstream.server_port}/v1",
            "qyflow.engine.model-api-key": "benchmark-local",
        }
        require(not tcp_ready(port), f"Engine port {port} is already in use")
        command = [self.java, "-Xms128m", "-Xmx512m", "-jar", self.args.jar]
        command.extend(f"--{name}={value}" for name, value in properties.items())
        with log.open("wb") as output:
            process = subprocess.Popen(command, env=env, cwd=self.workdir, stdin=subprocess.DEVNULL,
                                       stdout=output, stderr=subprocess.STDOUT)
        self.processes[port] = process, log

    def ready(self, port, mode):
        process, log = self.processes[port]
        wait_for(f"engine {port}", lambda: request_json(port, "/actuator/health")["status"] == "UP",
                 process, log)
        overview = request_json(port, "/api/v1/governance/overview")
        cache = overview["cache"]
        require(tuple(cache[key] for key in ("enabled", "l1Enabled", "l2Enabled"))
                == tuple(value == "true" for value in CACHE_MODES[mode]), "Engine cache mode mismatch")
        require(overview["cluster"]["redisEnabled"] and overview["admission"]["mode"] == "redis",
                "Engine is not using Redis governance")
        return overview["cluster"]["instanceId"]

    def stop(self, port):
        process, _ = self.processes.pop(port)
        stop_process(process)
        require(not tcp_ready(port), f"Engine listener {port} still running")

    def close(self):
        with ExitStack() as stops:
            for port in self.processes:
                stops.callback(self.stop, port)

    def start_pair(self, mode):
        self.close()
        for port in self.ports:
            self.start(port, mode)
        instance_ids = [self.ready(port, mode) for port in self.ports]
        require(len(set(instance_ids)) == 2, "Expected two different engine instances")
        return instance_ids


CACHE_MODES = {
    "Direct DB": ("false", "false", "false"),
    "L1 Only": ("true", "true", "false"),
    "L1 + L2": ("true", "true", "true"),
}


def node(node_id, kind, name=None, **config):
    return {"id": node_id, "type": kind, "name": name or node_id, "position": {"x": 0.0, "y": 0.0},
            "config": config, "retry": {"maxRetries": 0, "backoffMs": 0, "fallbackOnError": False},
            "timeoutMs": None}


def edge(source, target, kind="NORMAL"):
    return {"id": f"{source}-{target}", "source": source, "target": target, "kind": kind,
            "conditionLabel": None}


def graph(name, nodes, edges):
    return {"id": name, "name": name, "description": None, "schemaVersion": 1,
            "nodes": nodes, "edges": edges, "metadata": {}}


def cache_graph(name, count, size):
    steps = [node(f"check-{i:03d}", "CONDITION", left=i, right=i, operator="equals",
                  description="") for i in range(count - 2)]
    nodes = [node("start", "START"), *steps, node("end", "END", template="cache-ok")]
    spec = graph(name, nodes, [edge(a["id"], b["id"]) for a, b in zip(nodes, nodes[1:])])
    # Spread schematic node annotations over real nodes. Published bytes are measured in MySQL.
    base_size = len(json_bytes(spec))
    require(base_size <= size, f"Base graph exceeds its target size: {base_size} > {size}")
    annotation_bytes, remainder = divmod(size - base_size, len(steps))
    annotation = "Deterministic DSL validation and graph metadata. "
    annotation = annotation * (annotation_bytes // len(annotation) + 1)
    for index, step in enumerate(steps):
        step["config"]["description"] = annotation[:annotation_bytes + (index < remainder)]
    return spec


def publish(port, spec):
    path = "/api/v1/workflows"
    request_json(port, path, spec)
    version = request_json(port, f"{path}/{spec['id']}/publish", {})
    return {"workflowId": spec["id"], "revision": version["revision"]}


def metric(port, name, statistic="COUNT", **tags):
    query = urlencode([("tag", f"{name}:{value}") for name, value in tags.items()])
    path = f"/actuator/metrics/{name}" + (f"?{query}" if query else "")
    data = request_json(port, path)
    return int(next(item["value"] for item in data["measurements"] if item["statistic"] == statistic))


def cache_metrics(port):
    values = {"origin": metric(port, "qyflow.dsl.origin"),
              "coalesced": metric(port, "qyflow.dsl.cache.coalesced"),
              "l1_bytes": metric(port, "qyflow.dsl.cache.l1.bytes", statistic="VALUE")}
    for layer in ("l1", "l2"):
        for result in ("hit", "miss"):
            values[f"{layer}_{result}"] = metric(port, "qyflow.dsl.cache.lookup", layer=layer, result=result)
    return values


def cache_sample(ports, fixture, count, mode, state):
    before = {port: cache_metrics(port) for port in ports}
    runs, wall = load(ports, 16, count, lambda _: fixture)
    require(all(run["summary"]["status"] == "SUCCEEDED" and run["summary"]["outputText"] == "cache-ok"
                for run in runs), f"Cache workload failed: {mode}/{state}")
    by_port = {}
    totals = Counter()
    for port in ports:
        end = cache_metrics(port)
        values = {key: value - before[port][key] for key, value in end.items()}
        values["l1_bytes"] = end["l1_bytes"]
        by_port[port] = values
        totals.update(values)
    for layer in ("l1", "l2"):
        hits, misses = totals[f"{layer}_hit"], totals[f"{layer}_miss"]
        totals[f"{layer}_hit_rate"] = hits / (hits + misses) if hits + misses else None
    if mode == "Direct DB":
        require(totals["origin"] == count and totals["l1_bytes"] == 0, "Direct DB metrics mismatch")
    elif state == "cold":
        require(1 <= totals["origin"] <= len(ports), f"Cold loads were not consolidated: {totals}")
    elif state == "hot":
        require(totals["l1_hit"] == count and totals["origin"] == 0, "Hot L1 metrics mismatch")
    elif mode == "L1 Only":
        require(totals["origin"] == 1 and totals["l2_hit"] == 0, "B restart L1 metrics mismatch")
    else:
        require(totals["l2_hit"] > 0 and totals["l2_miss"] == totals["origin"] == 0
                and totals["l1_hit"] + totals["l2_hit"] == count,
                f"B did not cold-start from Redis L2: {totals}")
    return {**timings(runs, wall), **totals, "per_port": by_port}


def experiment_a(engines, mysql):
    a, b = engines.ports
    rows = []
    sizes = (("small", 10, 4096), ("large", 100, 153600))
    for index, mode in enumerate(CACHE_MODES):
        progress(f"A | {mode}")
        _, original_b = engines.start_pair(mode)
        warmup = publish(a, cache_graph(f"warm-{index}", 10, 4096))
        load((a, b), 8, 24, lambda _: warmup)
        cross = []
        for name, count, target_bytes in sizes:
            workflow_id = f"cache-{index}-{name}"
            fixture = publish(a, cache_graph(workflow_id, count, target_bytes))
            nbytes = int(mysql.query("SELECT OCTET_LENGTH(spec_json) FROM wf_revision "
                                     f"WHERE workflow_id='{workflow_id}' AND revision={fixture['revision']}"))
            require(abs(nbytes - target_bytes) <= target_bytes * 0.01,
                    f"Stored DSL size {nbytes} differs from target {target_bytes}")
            info = {"size": name, "nodes": count, "dsl_bytes": nbytes, "mode": mode, "concurrency": 16}
            for state, requests in (("cold", 16), ("hot", 200)):
                rows.append({**info, "state": state,
                             **cache_sample((a, b), fixture, requests, mode, state)})
            # This separate revision has only ever been requested on A.
            inter = publish(a, cache_graph(f"cross-{index}-{name}", count, target_bytes))
            require(run_workflow(a, inter)["summary"]["status"] == "SUCCEEDED", "A cross-instance warmup failed")
            cross.append((info, inter))
        engines.stop(b)
        engines.start(b, mode)
        require(engines.ready(b, mode) != original_b, "Instance B did not restart")
        for info, fixture in cross:
            rows.append({**info, "state": "restart", **cache_sample((b,), fixture, 16, mode, "restart")})
    return rows


def research_graph():
    roles = ("tech", "risk", "market", "join", "compensation")
    names = ("技术分析", "风险分析", "市场分析", "汇总 Agent", "异常补偿")
    task = "QYFLOW_REQUEST={{inputs.requestId}}"
    agents = [
        node(role, "AGENT_GRAPH", label, task=task if role != "join" else
             task + " {{nodes.tech.output}} {{nodes.risk.output}} {{nodes.market.output}}",
             maxSteps=1, maxToolCalls=0, tools=[], model={"modelPool": "research"})
        for role, label in zip(roles, names)
    ]
    edges = [edge("start", role) for role in roles[:3]] + [edge(role, "join") for role in roles[:3]]
    edges += [edge("risk", "compensation", "ON_ERROR"), edge("compensation", "join"), edge("join", "end")]
    return graph("bench-research", [node("start", "START"), *agents,
                                   node("end", "END", template="{{nodes.join.output}}")], edges)


def experiment_b(engines, upstream):
    fixture = publish(engines.ports[0], research_graph())

    def request(prefix, index, limit):
        marker = f"{prefix}-{index}"
        return {**fixture, "maxConcurrency": limit, "tenantId": marker, "inputs": {"requestId": marker}}

    upstream.configure(80, 220)
    load(engines.ports, 4, 8, lambda index: request("warm-b", index, 4))
    rows = []
    for concurrency, count in ((1, 10), (8, 24)):
        for limit in (1, 4):
            prefix = f"b-{concurrency}-{limit}"
            progress(f"B | client c={concurrency}, DAG c={limit}")
            upstream.configure(80, 220)
            runs, wall = load(engines.ports, concurrency, count,
                              lambda index: request(prefix, index, limit), inspect_events=True)
            observed = upstream.snapshot()
            require(observed["calls_by_request"] == {f"{prefix}-{i}": 4 for i in range(count)}
                    and observed["completed"] == count * 4 and not observed["active"],
                    f"Model calls mismatch in {prefix}: {observed}")
            for run in runs:
                summary = run["summary"]
                nodes = {record["nodeId"]: record for record in summary["timeline"]}
                require(summary["status"] == "SUCCEEDED" and summary["outputText"] == MOCK_OUTPUT
                        and summary["totalPromptTokens"] == 48 and summary["totalCompletionTokens"] == 32
                        and all(nodes[role]["status"] == "SUCCEEDED" and nodes[role]["attempts"] == 1
                                for role in ("tech", "risk", "market", "join"))
                        and run["events"]["node_start", "join"] == run["events"]["node_end", "join"] == 1
                        and nodes["compensation"]["status"] == "SKIPPED"
                        and nodes["compensation"]["attempts"] == 0
                        and run["events"]["node_start", "compensation"] == 0
                        and summary["edgeStates"]["risk-compensation"] == "SKIPPED"
                        and summary["edgeStates"]["compensation-join"] == "SKIPPED",
                        f"Run failed scheduler invariants: {summary}")
            rows.append({**timings(runs, wall), "concurrency": concurrency, "max_concurrency": limit,
                         "calls_per_run": observed["total_calls"] / count, "tokens_per_run": 80.0,
                         "output_consistency": 1.0, "compensation_skipped": count,
                         "peak_concurrency": observed["peak_concurrency"]})
        serial, parallel = rows[-2:]
        parallel["speedup"] = {f"p{p}": serial[f"p{p}_ms"] / parallel[f"p{p}_ms"] for p in (50, 95, 99)}
    return rows


def lease_counts(redis, tenant):
    prefix = "qyflow:admission:v1:{bench-admission}"
    return {"pool": redis.command("ZCARD", prefix + ":leases"),
            "tenant": redis.command("ZCARD", prefix + ":tenant:" + tenant)}


def ledger_rows(mysql, tenant):
    raw = mysql.query("SELECT run_id, status, total_tokens FROM wf_usage_ledger "
                      f"WHERE model_pool='bench-admission' AND tenant_id='{tenant}'")
    return [tuple(line.split("\t")) for line in raw.splitlines()]


def experiment_c(engines, mysql, redis, upstream):
    a, b = engines.ports
    fixture = publish(a, graph("bench-admission",
                               [node("start", "START"), node("model", "LLM", modelPool="bench-admission",
                                                            prompt="QYFLOW_REQUEST={{inputs.requestId}}"),
                                node("end", "END", template="{{nodes.model.output}}")],
                               [edge("start", "model"), edge("model", "end")]))

    def request(tenant, index):
        return {**fixture, "tenantId": tenant, "inputs": {"requestId": f"{tenant}-{index}"}}

    upstream.configure(50, 300)
    load((a, b), 4, 8, lambda i: request("warm-c", i))
    rows = []
    for tenant, count, wait in (("c1", 32, 0), ("c2", 20, 900)):
        progress(f"C | {tenant}, waitTimeoutMs={wait}")
        for port in (a, b):
            effective = request_json(port, "/api/v1/governance/limits", method="PUT",
                                     body={"defaultPoolLimit": 4, "defaultTenantLimit": 4,
                                           "waitTimeoutMs": wait})
            require(effective["mode"] == "redis" and effective["defaultPoolLimit"] == 4
                    and effective["defaultTenantLimit"] == 4 and effective["waitTimeoutMs"] == wait,
                    "Redis admission configuration mismatch")
        upstream.configure(50, 300)
        runs, wall = load((a, b), count, count, lambda i: request(tenant, i))
        observed = upstream.snapshot()
        admitted = rejected = rejected_calls = 0
        expected_ledger = Counter()
        for index, run in enumerate(runs):
            summary = run["summary"]
            calls = observed["calls_by_request"].get(f"{tenant}-{index}", 0)
            if summary["status"] == "SUCCEEDED":
                require(calls == 1 and summary["outputText"] == MOCK_OUTPUT, f"Bad admitted run: {summary}")
                admitted += 1
                expected_ledger[summary["runId"], "SETTLED", "20"] += 1
            else:
                require(summary["status"] == "REJECTED" and run["error_code"] == "ADMISSION_REJECTED",
                        f"Unexpected admission result: {summary}")
                rejected += 1
                rejected_calls += calls
        zcard = lease_counts(redis, tenant)
        ledger = ledger_rows(mysql, tenant)
        require(observed["peak_concurrency"] == 4 and observed["total_calls"] == observed["completed"] == admitted
                and rejected_calls == 0 and observed["active"] == 0 and zcard == {"pool": 0, "tenant": 0}
                and Counter(ledger) == expected_ledger,
                f"Admission/cleanup mismatch: {observed}, ZCARD={zcard}, admitted={admitted}, ledger={ledger}")
        require((admitted == 4 and rejected == 28) if wait == 0 else admitted > 4,
                f"Unexpected admission count: {admitted} admitted, {rejected} rejected")
        rows.append({**timings(runs, wall), "phase": tenant.upper(), "wait_timeout_ms": wait,
                     "admitted": admitted, "rejected": rejected, "rejected_upstream_calls": rejected_calls,
                     "peak_concurrency": observed["peak_concurrency"], "upstream_calls": observed["total_calls"],
                     "settled_rows": len(ledger), "zcard": zcard})

    progress("C | C3, cancel A from B")
    upstream.configure(50, 2000)
    opened = threading.Event()
    run_ids = []

    def remember_run(run_id):
        if not opened.is_set():
            run_ids.append(run_id)
            opened.set()

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(run_workflow, a, request("c3", 0), remember_run)
        require(upstream.first_token.wait(5) and opened.wait(5), "C3 did not start streaming")
        started = time.perf_counter()
        reply = request_json(b, f"/api/v1/runs/{run_ids[0]}/cancel", {})
        require(reply == {"runId": run_ids[0], "cancelled": True}, f"Instance B cancel failed: {reply}")
        run = future.result(timeout=8)
        cancel_ms = (time.perf_counter() - started) * 1000
    wait_for("upstream disconnect", lambda: upstream.snapshot()["active"] == 0, timeout=3)
    observed = upstream.snapshot()
    zcard = lease_counts(redis, "c3")
    history = request_json(b, f"/api/v1/runs/{run_ids[0]}")
    require(run["summary"]["status"] == history["status"] == "CANCELLED"
            and observed["calls_by_request"] == {"c3-0": 1} and observed["completed"] == 0
            and len(observed["disconnect_ms"]) == 1 and observed["disconnect_ms"][0] < 2050
            and zcard == {"pool": 0, "tenant": 0}, f"Cross-instance cancel failed: {observed}, ZCARD={zcard}")
    ledger = ledger_rows(mysql, "c3")
    require(ledger == [(run_ids[0], "PENDING_RECONCILE", "0")],
            f"Expected one partial call pending usage reconciliation: {ledger}")
    return {"bursts": rows, "cancel": {"status": history["status"], "cancel_ms": cancel_ms,
            "upstream_disconnect_ms": observed["disconnect_ms"][0], "upstream_calls": observed["total_calls"],
            "upstream_completed": observed["completed"], "pending_reconcile_rows": len(ledger),
            "zcard": zcard, "stream_ms": 2000}}


def machine():
    cpu = platform.processor() or platform.machine()
    memory_gib = None
    if platform.system() == "Windows":
        shell = shutil.which("powershell")
        if shell:
            data = json.loads(capture([shell, "-NoProfile", "-Command",
                                       "[Console]::OutputEncoding=[Text.Encoding]::UTF8;"
                                       "@{cpu=(Get-CimInstance Win32_Processor | Select-Object -First 1).Name;"
                                       "bytes=(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory}"
                                       " | ConvertTo-Json -Compress"]))
            cpu, memory_gib = data["cpu"], data["bytes"] / 1024**3
    elif Path("/proc/cpuinfo").is_file():
        model = re.search(r"^model name\s*:\s*(.+)$", Path("/proc/cpuinfo").read_text(), re.MULTILINE)
        cpu = model[1] if model else cpu
        if hasattr(os, "sysconf"):
            memory_gib = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") / 1024**3
    return {"os": platform.platform(), "cpu": cpu.strip(), "logical_cpus": os.cpu_count(),
            "memory_gib": round(memory_gib, 1) if memory_gib else None}


def report(data):
    env = data["environment"]
    ram = f'{env["memory_gib"]:.1f} GiB' if env["memory_gib"] is not None else "未采集"
    lines = [
        "# QYFlow 双实例量化压测报告", "",
        f'采集时间 {data["generated_at"]}。A、B 两个 JVM 与压测客户端运行于同一台主机，'
        "共用独立的 MySQL schema 和 Redis 进程。上游模型由本地 HTTP SSE 服务提供可控延迟。", "",
        "| 环境 | 实测配置 |", "|---|---|",
        f'| 主机 | {env["os"]} · {env["cpu"]} · {env["logical_cpus"]} 逻辑核 · {ram} |',
        f'| 运行时 | Java {env["java"]} · Python {env["python"]} |',
        f'| 存储 | MySQL {env["mysql"]} · Redis {env["redis"]} |',
        f'| 实例 | A {env["engine_ports"][0]} · B {env["engine_ports"][1]} · 每 JVM 128–512 MiB 堆 |', "",
        "## 方法", "",
        "- 所有请求通过真实 HTTP POST 发起并消费 SSE 至结束。延迟从客户端提交请求到收到终态帧，"
        "按 nearest-rank 计算百分位。QPS 以请求总数除以整批墙钟时间，包含 SSE 连接收尾。",
        "- 每批客户端线程经屏障同步起跑。双实例请求交替分配，c=1 依次访问 A、B。"
        "数据为单机单轮实测，包含 JDBC、Redis、执行、持久化与 SSE 的端到端开销。",
        "- 实验 A 使用独立修订预热 JVM。冷键首轮与热态复用同一测量键。重启场景使用仅在 A 跑过的独立修订版，"
        "B 真实重启后承接整批请求。图由条件节点和定长配置注释组成，DSL 字节数取自 MySQL OCTET_LENGTH(spec_json)。",
        "- A 的 Actuator 计数采用阶段前后差值，L1 字节取阶段结束时被测实例合计。"
        "命中率分母为该层的命中数与未命中数，“—”表示该层无查找。"
        "DB origin 统计修订正文读取，每次运行仍查询发布元数据并对正文反序列化和编译。",
        "- B 和 C 的上游计数来自 HTTP mock，按请求标记核对。"
        "用量固定为每次调用 12 个输入及 8 个输出 token。", "",
        "## 实验 A · 不可变 DSL 多级缓存", "",
        "| 图规模 | 模式 | 状态 | c / 请求 | QPS | P50 ms | P95 ms | P99 ms | DB origin | L1 命中 | L2 命中 | 单飞合并 | L1 字节 |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    states = {"cold": "双实例冷键", "hot": "双实例热态", "restart": "A 热 / B 重启"}
    for row in sorted(data["A"], key=lambda item: (item["nodes"], list(CACHE_MODES).index(item["mode"]),
                                                   list(states).index(item["state"]))):
        rates = []
        for layer in ("l1", "l2"):
            rate = row[f"{layer}_hit_rate"]
            rates.append("—" if rate is None else
                         f"{rate:.0%} ({row[f'{layer}_hit']}/{row[f'{layer}_hit'] + row[f'{layer}_miss']})")
        lines.append(f'| {row["nodes"]} 节点 / {row["dsl_bytes"]:,} B | {row["mode"]} | {states[row["state"]]} '
                     f'| 16 / {row["requests"]} | {row["qps"]:.2f} | {row["p50_ms"]:.2f} | {row["p95_ms"]:.2f} '
                     f'| {row["p99_ms"]:.2f} | {row["origin"]} | {rates[0]} | {rates[1]} '
                     f'| {row["coalesced"]} | {row["l1_bytes"]:,} |')
    lines += ["", "L1 + L2 模式下，B 重启后的每次 L2 查找均命中。首次查找后，同一批的其余请求可由新填充的 L1 服务。"
              "两种图规模的修订正文回源均为 0。冷键阶段的单飞合并作用域为单个 JVM。", "",
              "## 实验 B · 多 Agent DAG 串并行对照", "",
              "三个原生 Agent 并行分析后进入汇总 Agent。异常补偿支路以 ON_ERROR 接入，并参与汇合的边状态决议。"
              "上游首字延迟 80 ms，后续流持续 220 ms。", "",
              "| 客户端 c / 请求 | DAG 上限 | QPS | P50 ms | P95 ms | P99 ms | P50/P95/P99 加速 | 上游峰值 |",
              "|---|---:|---:|---:|---:|---:|---|---:|"]
    for row in data["B"]:
        speed = " / ".join(f'{value:.3f}×' for value in row.get("speedup", {}).values()) or "—"
        lines.append(f'| {row["concurrency"]} / {row["requests"]} | {row["max_concurrency"]} '
                     f'| {row["qps"]:.2f} | {row["p50_ms"]:.2f} | {row["p95_ms"]:.2f} | {row["p99_ms"]:.2f} '
                     f'| {speed} | {row["peak_concurrency"]} |')
    n = sum(row["requests"] for row in data["B"])
    lines += ["", f"{n}/{n} 次运行逐次验证通过。每次恰好 4.0 次模型调用、80.0 token，"
              "输出一致率 100%。汇总节点只启动并完成一次，补偿节点及其传出边均为 SKIPPED。", "",
              "## 实验 C · Redis Lua 准入、主动取消与用量账本", "",
              "每批使用同一租户，模型池与租户上限均为 4。C1、C2 的模型时长为 350 ms"
              "（50 ms 首字 + 300 ms 后续流）。拒绝由终态 ADMISSION_REJECTED 与上游请求标记联合核对。", "",
              "| 阶段 | 同步请求 | 等待 ms | 准入 | 拒绝 | 上游峰值 | 拒绝请求的上游调用 | ZCARD 池 / 租户 | MySQL SETTLED |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for row in data["C"]["bursts"]:
        lines.append(f'| {row["phase"]} | {row["requests"]} | {row["wait_timeout_ms"]} | {row["admitted"]} '
                     f'| {row["rejected"]} | {row["peak_concurrency"]} | {row["rejected_upstream_calls"]} '
                     f'| {row["zcard"]["pool"]} / {row["zcard"]["tenant"]} | {row["settled_rows"]} |')
    cancel = data["C"]["cancel"]
    lines += ["", f'**C3 跨实例主动取消。** A 开始 2,000 ms 上游流后，由 B 发起取消。'
              f'从取消请求发送到 A 的 SSE 结束耗时 {cancel["cancel_ms"]:.2f} ms。'
              f'上游在调用开始后 {cancel["upstream_disconnect_ms"]:.2f} ms 观察到断连，'
              f'完成 {cancel["upstream_completed"]}/{cancel["upstream_calls"]} 次。'
              f'两实例观察到终态 {cancel["status"]}，池和租户 ZCARD 均为 0。'
              "MySQL 保留 1 条 PENDING_RECONCILE 记录，调用已输出部分内容，上游尚未发出最终 token 用量。", "",
              "复现命令见[项目 README](../README.md)。完整机器可读汇总由同次运行输出为 "
              "qyflow-bench/results.json。", ""]
    return "\n".join(lines)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mysql-host", default=HOST)
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default=os.environ.get("QYFLOW_BENCH_MYSQL_PASSWORD", "123456"),
                        help="MySQL password. Prefer setting QYFLOW_BENCH_MYSQL_PASSWORD in the environment.")
    parser.add_argument("--test-db", default="qyflow_bench", help="Name of a new, isolated MySQL database")
    parser.add_argument("--keep-db", action="store_true", help="Keep the database for inspection")
    parser.add_argument("--redis-port", type=int, default=16381)
    parser.add_argument("--redis-dir", default=os.environ.get("QYFLOW_BENCH_REDIS_DIR", ""),
                        help="Directory containing redis-server. Defaults to PATH lookup.")
    parser.add_argument("--port-a", type=int, default=18081)
    parser.add_argument("--port-b", type=int, default=18082)
    parser.add_argument("--jar", default=ROOT / "qyflow-engine/target/qyflow-engine.jar", type=Path)
    return parser.parse_args()


def main():
    args = parse_args()
    ports = (args.port_a, args.port_b, args.redis_port)
    require(len(set(ports)) == 3 and all(1 <= port <= 65535 for port in ports),
            "Benchmark listeners need three distinct valid ports")
    require(not any(tcp_ready(port) for port in ports), f"Benchmark ports already in use: {ports}")
    require(args.jar.is_file(), f"Build the engine jar first: {args.jar}")
    args.jar = str(args.jar.resolve())
    java = executable("java")
    mysql = Mysql(args)
    redis = Redis(args.redis_port)
    filename = "redis-server.exe" if os.name == "nt" else "redis-server"
    binary = executable("redis-server", Path(args.redis_dir) / filename if args.redis_dir else None)
    env = {**machine(), "java": capture([java, "-version"]).splitlines()[0].split('"')[1],
           "python": platform.python_version(), "engine_ports": list(ports[:2])}
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="qyflow-bench-")))
        env["mysql"] = stack.enter_context(mysql.database(args.keep_db))
        env["redis"] = stack.enter_context(redis.server(binary, directory))
        upstream = stack.enter_context(mock_server())
        engines = Engines(args, upstream, java, directory)
        stack.callback(engines.close)
        data = {"environment": env, "A": experiment_a(engines, mysql),
                "B": experiment_b(engines, upstream),
                "C": experiment_c(engines, mysql, redis, upstream)}
    data["generated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    report_path = ROOT / "docs/benchmark-report.md"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report(data), encoding="utf-8")
    (ROOT / "qyflow-bench/results.json").write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    progress("All benchmark assertions passed. Wrote docs/benchmark-report.md and qyflow-bench/results.json")


if __name__ == "__main__":
    main()
