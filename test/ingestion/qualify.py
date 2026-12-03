#!/usr/bin/env python3
"""Local OTLP/S3 faults and native persistent-queue replay; no container runtime."""

import argparse
import contextlib
from datetime import datetime, timezone
import http.server
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(check, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.05)
    raise AssertionError("condition did not become true before deadline")


class Fixture:
    def __init__(self):
        self.objects = {}
        self.fail_put = False
        self.allow_put = threading.Event()
        self.allow_put.set()
        self.put_started = threading.Event()
        self.failed_keys = []
        self.hot_status = 200
        self.attempts = []
        self.accepted = []
        self.lock = threading.Lock()

    def handler(self):
        fixture = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def respond(self, code, body=b"", content_type="application/octet-stream"):
                self.send_response(code)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(body)

            def do_PUT(self):
                key = urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
                body = self.rfile.read(int(self.headers["Content-Length"]))
                fixture.put_started.set()
                if not fixture.allow_put.wait(30):
                    self.respond(504)
                    return
                if fixture.fail_put:
                    with fixture.lock:
                        fixture.failed_keys.append(key)
                    self.respond(503, b"<Error><Code>ServiceUnavailable</Code></Error>", "application/xml")
                    return
                with fixture.lock:
                    if key in fixture.objects:
                        self.respond(412)
                        return
                    fixture.objects[key] = body
                self.respond(200)

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with fixture.lock:
                    fixture.attempts.append(body)
                    if fixture.hot_status == 200:
                        fixture.accepted.append(body)
                self.respond(fixture.hot_status, b"", "application/x-protobuf")

        return Handler


@contextlib.contextmanager
def fixture_server():
    fixture = Fixture()
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), fixture.handler())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield fixture, server.server_port
    finally:
        fixture.allow_put.set()
        server.shutdown()
        server.server_close()
        thread.join()


@contextlib.contextmanager
def collector(binary, config, directory, name, feature_gate=False):
    path = directory / (name + ".yaml")
    path.write_text(config)
    log = (directory / (name + ".log")).open("wb")
    command = [binary, "--config", str(path)]
    if feature_gate:
        command.append("--feature-gates=stanza.synchronousLogEmitter")
    environment = dict(os.environ, AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture",
                       AWS_EC2_METADATA_DISABLED="true")
    process = subprocess.Popen(command, stdout=log, stderr=log, env=environment)
    try:
        time.sleep(0.3)
        assert process.poll() is None, (directory / (name + ".log")).read_text()
        yield process
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        log.close()


def http_export(port, marker):
    payload = {"resourceLogs": [{
        "resource": {"attributes": [
            {"key": "k8s.cluster.name", "value": {"stringValue": "fixture"}},
            {"key": "sts_api_key", "value": {"stringValue": "fixture-transport-credential"}},
        ]},
        "scopeLogs": [{"logRecords": [{
            "timeUnixNano": str(time.time_ns()),
            "eventName": "application.fixture",
            "body": {"stringValue": marker},
        }]}],
    }]}
    request = urllib.request.Request(f"http://127.0.0.1:{port}/v1/logs",
                                    data=json.dumps(payload).encode(),
                                    headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def platform_config(port, grpc_port, fixture_port, hot_name, hot_config, case):
    batch_rows = 3 if case in ("aggregate", "byte_split") else 1
    batch_bytes = 220 if case == "byte_split" else 16777216
    capacity = 2 if case == "queue_full" else 64
    return f"""
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:{port}
      grpc:
        endpoint: 127.0.0.1:{grpc_port}
connectors:
  forward: {{}}
processors:
  batch/logArchive:
    timeout: 5s
    send_batch_size: {batch_rows}
    send_batch_max_size: {batch_rows}
extensions:
  stsarchiveparquet: {{}}
exporters:
{hot_config}
  awss3/logs:
    encoding: stsarchiveparquet
    encoding_file_extension: parquet
    s3uploader:
      region: eu-west-1
      s3_bucket: fixture
      s3_prefix: installations/fixture/logs
      endpoint: http://127.0.0.1:{fixture_port}
      s3_force_path_style: true
      s3_partition_timezone: UTC
      s3_partition_format: "%Y-%m-%d"
      file_prefix: data-
      unique_key_func_name: uuidv7
      retry_max_attempts: 1
    timeout: 30s
    retry_on_failure:
      enabled: false
    sending_queue:
      enabled: true
      sizer: requests
      queue_size: {capacity}
      num_consumers: 1
      block_on_overflow: false
      wait_for_result: false
      batch:
        sizer: bytes
        min_size: 1
        max_size: {batch_bytes}
service:
  extensions: [stsarchiveparquet]
  telemetry:
    logs:
      level: debug
    metrics:
      level: none
  pipelines:
    logs:
      receivers: [otlp]
      exporters: [forward]
    logs/hot:
      receivers: [forward]
      exporters: [{hot_name}]
    logs/archive:
      receivers: [forward]
      processors: [batch/logArchive]
      exporters: [awss3/logs]
"""


def export(args, protocol, port, grpc_port, marker, expect_success=True):
    if protocol == "http":
        status, body = http_export(port, marker)
        assert status == (200 if expect_success else 503), (marker, status, body)
        if expect_success:
            partial = json.loads(body or b"{}").get("partialSuccess", {})
            assert int(partial.get("rejectedLogRecords", 0)) == 0, body
    else:
        output = subprocess.check_output([args.grpc_client, "--endpoint", f"127.0.0.1:{grpc_port}",
                                          "--marker", marker], timeout=10)
        result = json.loads(output)
        status = result["grpc_code"]
        assert status == ("OK" if expect_success else "Unavailable"), (marker, result)
        if expect_success:
            assert result["rejected_records"] == 0, result
    return status


def assert_hot_received(args, fixture, marker):
    if args.clickhouse_http:
        query = f"SELECT count() FROM otel.otel_logs_v1 WHERE Body='{marker}' FORMAT TSV"
        url = args.clickhouse_http + "/?query=" + urllib.parse.quote(query)

        def present():
            with urllib.request.urlopen(url, timeout=3) as response:
                return int(response.read()) >= 1
    else:
        def present():
            with fixture.lock:
                return any(marker.encode() in body for body in fixture.accepted)

    wait_until(present)


def archive_batches(fixture, clickhouse):
    batches = []
    for key, body in fixture.objects.items():
        match = re.fullmatch(r"/fixture/installations/fixture/logs/(\d{4}-\d{2}-\d{2})/"
                             r"data-logs_([0-9a-f-]{36})\.parquet", key)
        assert match, key
        object_id = uuid.UUID(match[2])
        assert object_id.version == 7, key
        timestamp = (object_id.int >> 80) / 1000
        assert match[1] == datetime.fromtimestamp(timestamp, timezone.utc).date().isoformat(), key
        query = "SELECT Body, ResourceStrings, batch_id, ordinal FROM table ORDER BY ordinal FORMAT JSONEachRow"
        data = subprocess.check_output([clickhouse, "local", "--max_threads", "2", "--input-format", "Parquet",
                                        "--query", query], input=body, timeout=15)
        rows = [json.loads(line) for line in data.splitlines()]
        assert rows and len({row["batch_id"] for row in rows}) == 1, key
        assert [int(row["ordinal"]) for row in rows] == list(range(len(rows))), key
        for row in rows:
            assert row["ResourceStrings"] == {"k8s.cluster.name": "fixture"}, row
        assert b"fixture-transport-credential" not in body, key
        batches.append([row["Body"] for row in rows])
    return batches


def platform_case(args, directory, protocol, case):
    port = free_port()
    grpc_port = free_port()
    marker = f"archive-qualification-{case}-{time.time_ns()}"
    with fixture_server() as (fixture, fixture_port):
        if args.clickhouse_native:
            hot_name = "clickhousests/hot"
            hot_config = f"""  {hot_name}:
    endpoint: {args.clickhouse_native}
    database: otel
    create_resources_table: false
    create_traces_table: false"""
        else:
            hot_name = "otlp_http/hot"
            hot_config = f"""  {hot_name}:
    endpoint: http://127.0.0.1:{fixture_port}
    compression: none
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false"""
        config = platform_config(port, grpc_port, fixture_port, hot_name, hot_config, case)
        fixture.fail_put = case == "cold_failure"
        if case == "queue_full":
            fixture.allow_put.clear()
        if case == "hot_failure":
            fixture.hot_status = 503
        markers = [marker]
        run_name = protocol + "-" + case
        with collector(args.collector, config, directory, run_name):
            try:
                status = export(args, protocol, port, grpc_port, marker, case != "hot_failure")
                if case == "queue_full":
                    assert fixture.put_started.wait(5), "S3 did not receive the blocked upload"
                    markers.extend(f"queued-{i}-{time.time_ns()}" for i in range(8))
                elif case in ("aggregate", "byte_split"):
                    markers.extend(f"batched-{i}-{time.time_ns()}" for i in range(2))
                elif case == "cold_failure":
                    wait_until(lambda: bool(fixture.failed_keys))
                    assert_hot_received(args, fixture, marker)
                    fixture.fail_put = False
                    markers.append(f"recovered-{time.time_ns()}")
                for value in markers[1:]:
                    export(args, protocol, port, grpc_port, value)
                if case != "hot_failure":
                    for value in markers:
                        assert_hot_received(args, fixture, value)
                else:
                    assert fixture.attempts and not fixture.accepted
                if case == "queue_full":
                    wait_until(lambda: "sending queue is full" in (directory / (run_name + ".log")).read_text())
                    assert not fixture.objects, "S3 gate unexpectedly open"
            finally:
                fixture.allow_put.set()
            wait_until(lambda: bool(fixture.objects))
        batches = archive_batches(fixture, args.clickhouse)
        if case == "queue_full":
            assert all(len(batch) == 1 for batch in batches), batches
            archived = [batch[0] for batch in batches]
            assert marker in archived and set(archived) < set(markers), batches
            assert len(set(archived)) == len(archived), batches
        elif case == "byte_split":
            assert sorted(batches) == sorted([value] for value in markers), batches
        else:
            expected = markers[1:] if case == "cold_failure" else markers
            assert batches == [expected], batches
        assert len(fixture.failed_keys) == (1 if case == "cold_failure" else 0), fixture.failed_keys
        return {"case": case, "protocol": protocol, "status": status, "parquet_files": len(batches),
                "archived_rows": sum(map(len, batches)), "requests": len(markers),
                "hot": hot_name, "failed_puts": len(fixture.failed_keys)}


def platform_cases(args, directory):
    cases = ["aggregate", "byte_split", "cold_failure", "queue_full"]
    if not args.clickhouse_native:
        cases.append("hot_failure")
    return [platform_case(args, directory, protocol, case)
            for protocol in (["http", "grpc"] if args.grpc_client else ["http"])
            for case in cases]


def durable_config(directory, fixture_port, health_port):
    return f"""
extensions:
  file_storage/logs:
    directory: {directory}/checkpoints
    create_directory: true
    directory_permissions: "0700"
    fsync: true
    recreate: false
  file_storage/delivery:
    directory: {directory}/delivery
    create_directory: true
    directory_permissions: "0700"
    fsync: true
    recreate: false
  stslogsagent/logs:
    discovery_enabled: false
    fixed_mode: native
    delivery_mode: durable_queue
    state_directory: {directory}/controller
    health_endpoint: 127.0.0.1:{health_port}
receivers:
  filelog/pods:
    include: [{directory}/input.log]
    start_at: beginning
    poll_interval: 50ms
    preserve_trailing_whitespaces: true
    storage: file_storage/logs
    max_concurrent_files: 1
    retry_on_failure:
      enabled: true
      initial_interval: 100ms
      max_interval: 200ms
      max_elapsed_time: 0s
connectors:
  stslogsroute/logs:
    controller_extension: stslogsagent/logs
    promtail_pipeline: logs/promtail
    native_pipeline: logs/native
    max_concurrent_calls: 3
    max_record_bytes: 262144
    max_request_bytes: 1048576
    export_lifetime: 55s
exporters:
  stsk8slogs/promtail:
    endpoint: http://127.0.0.1:{fixture_port}/stsAgent/logs/k8s
    cluster_name: fixture
    api_key: fixture
    timeout: 1s
    retry_on_failure:
      enabled: true
      initial_interval: 100ms
      max_interval: 200ms
      max_elapsed_time: 1s
    sending_queue:
      enabled: false
  otlp_http/native:
    endpoint: http://127.0.0.1:{fixture_port}
    timeout: 1s
    compression: none
    retry_on_failure:
      enabled: true
      initial_interval: 100ms
      max_interval: 200ms
      max_elapsed_time: 0s
    sending_queue:
      enabled: true
      storage: file_storage/delivery
      queue_size: 2
      num_consumers: 1
      block_on_overflow: false
      wait_for_result: false
service:
  extensions: [file_storage/logs, file_storage/delivery, stslogsagent/logs]
  telemetry:
    logs:
      level: debug
    metrics:
      level: none
  pipelines:
    logs/input:
      receivers: [filelog/pods]
      exporters: [stslogsroute/logs]
    logs/promtail:
      receivers: [stslogsroute/logs]
      exporters: [stsk8slogs/promtail]
    logs/native:
      receivers: [stslogsroute/logs]
      exporters: [otlp_http/native]
"""


def durable_case(args, directory):
    with fixture_server() as (fixture, fixture_port):
        fixture.hot_status = 503
        health_port = free_port()
        config = durable_config(directory, fixture_port, health_port)
        input_path = directory / "input.log"
        markers = [f"durable-fixture-{i}-{time.time_ns()}" for i in range(6)]
        input_path.write_text("")
        binary = getattr(args, "agent_collector", "") or args.collector
        with collector(binary, config, directory, "durable-before", True) as process:
            for marker in markers:
                with input_path.open("a") as output:
                    output.write(marker + "\n")
                    output.flush()
                    os.fsync(output.fileno())
                time.sleep(0.2)
            wait_until(lambda: len(fixture.attempts) > 2)
            time.sleep(0.3)
            logs = (directory / "durable-before.log").read_text()
            assert "queue is full" in logs.lower(), "saturation was not exercised"
            assert not fixture.accepted, "outage unexpectedly accepted by destination"
            assert list((directory / "delivery").iterdir()), "no persistent delivery database"
            process.kill()
            process.wait()
        # Prove that admitted records replay from the queue even without their source file.
        queued_marker = markers[0].encode()
        assert any(queued_marker in body for body in fixture.attempts)
        saved_input = input_path.rename(directory / "input.held")
        fixture.hot_status = 200
        with collector(binary, config, directory, "durable-after", True):
            wait_until(lambda: any(queued_marker in body for body in fixture.accepted), seconds=15)
            saved_input.rename(input_path)
            wait_until(lambda: all(any(marker.encode() in payload for payload in fixture.accepted)
                                   for marker in markers), seconds=15)
        assert (directory / "checkpoints").stat().st_mode & 0o077 == 0
        assert (directory / "delivery").stat().st_mode & 0o077 == 0
        return {"case": "durable_restart_queue_full", "records_recovered": len(markers),
                "accepted_requests": len(fixture.accepted), "forced_kill": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector", required=True)
    parser.add_argument("--agent-collector", default="", help="separate shipped agent binary for durable replay")
    parser.add_argument("--grpc-client", default="", help="optional compiled cmd/otlpfixture client")
    parser.add_argument("--clickhouse", default="clickhouse", help="ClickHouse binary for reading Parquet locally")
    parser.add_argument("--clickhouse-native", default="")
    parser.add_argument("--clickhouse-http", default="")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--platform-only", action="store_true")
    args = parser.parse_args()
    if bool(args.clickhouse_native) != bool(args.clickhouse_http):
        parser.error("--clickhouse-native and --clickhouse-http must be supplied together")
    directory = (args.output or Path(tempfile.mkdtemp(prefix="cold-ingest-qualification-"))).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    results = platform_cases(args, directory)
    if not args.platform_only:
        results.append(durable_case(args, directory))
    (directory / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps({"artifacts": str(directory), "results": results}, indent=2))


if __name__ == "__main__":
    main()
