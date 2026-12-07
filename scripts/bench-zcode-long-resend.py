#!/usr/bin/env python3
"""Compare local bili builds on persisted ZCode Responses full resends. JSON to stdout."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
from queue import Empty
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
import uuid

LOOPBACK = "127.0.0.1"
MIB = 1024**2
MODEL = "bench-zcode-resend"
TOOLS = [{"type": "function", "name": "fixture_lookup", "parameters": {
    "type": "object", "properties": {"file": {"type": "string"}}, "required": ["file"],
}}]
VARIANTS = {"baseline-single": 1, "candidate-single": 1, "candidate-split": 2, "candidate-quad": 4}
DEFAULT_CASES = [(2.8, 12600), (16, 10500), (25, 12700)]
# Round-robin assignment gives each of the two workers one 16 and one 25 MiB case.
FOUR_CASES = [(16, 10500), (25, 12700), (25, 12700), (16, 10500)]
SINGLE_CASES = [(16, 10500), (25, 12700), (16, 10500)]
SHORT_DELAYS = (.05, .20)
PLUGIN_STATUS = "/__bili/plugin/status?conversationId=zcode&fallback=latest"
PLUGIN_STATUS_TIMEOUT = 2
LABEL = re.compile(r"\bbench-(\d+)-(seed|long|short)-(\d+)(?:-(\d+))?\b")
RANGE = re.compile(r"^ *(m\d+)[–—-](m\d+) +\((\d+) msgs,[^\n]*", re.MULTILINE)
LOCAL = re.compile(r"\[([^\]]+)\] request: (\d+) msgs,.*?local=(\d+)ms")
SLOW_INGEST = re.compile(r"slow-ingest: (\S+) path=(full|delta) took=(\d+)ms")
REF_TIME = re.compile(r'(\x3cacp tokens=\\"\d+\\" type=\\"[\w-]+\\" time=\\")[^"\\]+(\\"\x3em\d+\x3c/acp\x3e)')


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def digest(value):
    canonical = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256(REF_TIME.sub(r"\g<1>fixture-time\g<2>", canonical).encode()).hexdigest()


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def ms(start):
    return round((time.perf_counter() - start) * 1000, 3)


def message(role, text):
    return {"type": "message", "role": role, "content": [
        {"type": "output_text" if role == "assistant" else "input_text", "text": text},
    ]}


def reply_text(label):
    return f"Synthetic reply for {label}."


def summary_text(case):
    return (f"BENCH-SUMMARY-{case}. Earlier synthetic turns recorded numbered local build checks, "
            "including fixture lookups and their results. The checks completed successfully. "
            "Later fixture history remains available for continuing the experiment.")


def body_prefix(items):
    fields = {"model": MODEL, "stream": True, "max_output_tokens": 512, "tools": TOOLS,
              "instructions": "Continue the synthetic local benchmark conversation."}
    return encode(fields)[:-1] + b',"input":[' + encode(items)[1:-1]


def conversation_id(seed, name):
    return str(uuid.uuid5(uuid.NAMESPACE_OID, f"bili-zcode-resend/{seed}/{name}"))


def short_request(turn, index):
    label = f"bench-3-short-{turn}-{index}"
    return label, body_prefix([message("user", label)]) + b"]}"


class Fixture:
    def __init__(self, case, target_mib, count, window, seed):
        self.case = case
        self.count = count
        self.target_mib = target_mib
        self.sid = conversation_id(seed, f"long/{case}")
        self.seed_label = f"bench-{case}-seed-0"
        items = []
        padded = []
        for i in range(count):
            tool_id = f"call_bench_{case}_{i - i % 32}"
            text = f"Fixture {case} history item {i:05d}. Local build checks completed."
            if i == count // 2 - count // 2 % 32:
                text += f" BENCH-COVERED-{case}."
            if i % 32 == 2:
                items.append({"type": "function_call", "call_id": tool_id, "name": "fixture_lookup",
                              "arguments": encode({"file": f"fixture-{case}-{i}.txt"}).decode()})
            elif i % 32 == 3:
                items.append({"type": "function_call_output", "call_id": tool_id, "output": text})
                if i < count * 4 // 5:
                    padded.append((items[-1], "output"))
            else:
                item = message("user" if i % 2 == 0 else "assistant", text)
                items.append(item)
                if 32 <= i < count * 4 // 5:
                    padded.append((item["content"][0], "text"))
        tail_id = f"call_bench_kept_{case}"
        items.extend([
            message("user", f"Verify the recent lookup BENCH-TAIL-{case}."),
            {"type": "function_call", "call_id": tail_id, "name": "fixture_lookup",
             "arguments": '{"file":"kept.txt"}'},
            {"type": "function_call_output", "call_id": tail_id, "output": f"BENCH-KEPT-TOOL-{case}."},
            message("user", self.seed_label),
        ])
        target = round(target_mib * MIB)
        extra = target - len(body_prefix(items)) - 2
        check(extra >= 0, f"case {case}: {count} fixture items exceed the requested {target_mib} MiB")
        size, remainder = divmod(extra, len(padded))
        filler = " verified build output" * (size // 22 + 2)
        for index, (item, field) in enumerate(padded):
            item[field] += filler[:size + (index < remainder)]
        self.prefix = body_prefix(items)
        # The local estimator counts repetitive ASCII at about 4 chars per token.
        # Seed above the raw estimate, then replay inside the smaller folded window.
        self.seed_window = max(window, math.ceil(target / 2))

    def replay(self, turn):
        label = f"bench-{self.case}-long-{turn}"
        tail = [message("assistant", reply_text(self.seed_label))]
        for i in range(turn + 1):
            prior_label = f"bench-{self.case}-long-{i}"
            tail.append(message("user", prior_label))
            if i < turn:
                tail.append(message("assistant", reply_text(prior_label)))
        return label, self.prefix + b"," + encode(tail)[1:] + b"}"


def verify_upstream(body, window, size):
    items = body["input"]
    last = items[-1]
    content = last["content"]
    text = content if isinstance(content, str) else content[0]["text"]
    match = LABEL.fullmatch(text.splitlines()[-1])  # ACP reference tags can precede the text.
    check(match is not None and last["role"] == "user",
          f"latest synthetic user message was lost: last items {encode(items[-2:])[:420]!r}")
    case, phase = match.group(1, 2)
    label = match[0]
    check(body.get("model") == MODEL and body.get("stream") is True, "model or stream changed")
    check([tool["name"] for tool in body.get("tools", [])] == ["fixture_lookup"], "tool declarations changed")
    summary = summary_text(case)
    summary_hash = None
    if phase == "short":
        unexpected = [item for item in items[:-1] if item.get("role") not in ("system", "developer")]
        check(not unexpected, f"short request acquired other history: {encode(unexpected)[:460]!r}")
    else:
        serialized = encode(items)
        covered = f"BENCH-COVERED-{case}.".encode() in serialized
        check(f"BENCH-TAIL-{case}.".encode() in serialized, "recent tail sentinel was lost")
        tool_items = [item for item in items if item["type"] in ("function_call", "function_call_output")]
        check(len(tool_items) % 2 == 0 and all(
            call["type"] == "function_call" and output["type"] == "function_call_output"
            and call["call_id"] == output["call_id"]
            for call, output in zip(tool_items[::2], tool_items[1::2])
        ), "forwarded tool calls lost their matching outputs")
        call_id = f"call_bench_kept_{case}"
        pairs = [item for item in tool_items if item.get("call_id") == call_id]
        check(len(pairs) == 2 and pairs[0].get("name") == "fixture_lookup"
              and f"BENCH-KEPT-TOOL-{case}." in pairs[1]["output"], "recent tool pair was lost or changed")
        occurrences = serialized.count(summary.encode())
        if phase == "seed":
            check(covered and occurrences == 0, "seed lost original sentinel or contained a summary")
        else:
            check(not covered and occurrences == 1, "folded sentinel or expected summary missing from replay")
            summary_hash = sha256(summary.encode()).hexdigest()
    usage = max(1, size // 4)
    if phase != "seed":
        check(usage + body.get("max_output_tokens", 512) <= window,
              f"mock context budget exceeded by {label} ({usage} estimated input tokens)")
    return label, usage, {"bytes": size, "items": len(items), "normalized_sha256": digest(body),
                          "summary_sha256": summary_hash}


def text_sse(label, usage):
    response_id = f"resp_{label}"
    text = reply_text(label)
    item = {"type": "message", "id": f"msg_{label}", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}
    response = {"id": response_id, "object": "response", "model": MODEL, "created_at": 1700000000}
    return [
        ("response.created", {"response": {**response, "status": "in_progress", "output": []}}),
        ("response.output_item.added", {"output_index": 0, "item": {**item, "status": "in_progress", "content": []}}),
        ("response.output_text.delta", {"item_id": item["id"], "output_index": 0, "content_index": 0, "delta": text}),
        ("response.output_item.done", {"output_index": 0, "item": item}),
        ("response.completed", {"response": {**response, "status": "completed", "output": [item],
            "usage": {"input_tokens": usage, "output_tokens": 8, "total_tokens": usage + 8}}}),
    ]


def serve_upstream(ready, records, window, delay):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path != "/fixture-notices":
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"v":1,"entries":[]}')

        def do_POST(self):
            variant = self.headers.get("x-bench-variant", "unknown")
            label = self.headers.get("x-bench-label", "unknown")
            try:
                check(self.path == "/v1/responses", f"unexpected upstream path {self.path}")
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                actual, usage, record = verify_upstream(json.loads(raw), window, len(raw))
                check(actual == label, f"expected upstream label {label}, got {actual}")
            except (RuntimeError, KeyError, ValueError, TypeError, OSError, IndexError) as error:
                records.put((variant, label, {"error": str(error)}))
                self.send_error(422, "fixture semantics failed")
                return
            records.put((variant, label, record))
            try:
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.end_headers()
                for index, (kind, data) in enumerate(text_sse(label, usage)):
                    if index == 2 and delay:
                        time.sleep(delay)
                    self.wfile.write(f"event: {kind}\ndata: ".encode() + encode({"type": kind, **data}) + b"\n\n")
                    self.wfile.flush()
            except OSError:
                pass  # A timed-out client may close its stream first.

    class FixtureServer(ThreadingHTTPServer):
        request_queue_size = 64

    with FixtureServer((LOOPBACK, 0), Handler) as server:
        ready.send(server.server_port)
        ready.close()
        server.serve_forever()


@contextmanager
def upstream(args):
    ctx = mp.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    with receiver, sender, closing(ctx.Queue()) as records:
        process = ctx.Process(target=serve_upstream, args=(sender, records, args.context_window, args.sse_delay))
        process.start()
        sender.close()
        try:
            check(receiver.poll(args.startup_timeout), "mock upstream failed to bind")
            yield receiver.recv(), records
        finally:
            process.terminate()
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join()
            process.close()


def request(port, path, timeout, body=None, headers=None):
    connection = HTTPConnection(LOOPBACK, port, timeout=timeout)
    try:
        connection.request("GET" if body is None else "POST", path, body,
                           {"connection": "close", "content-type": "application/json", **(headers or {})})
        return connection, connection.getresponse()
    except BaseException:
        connection.close()
        raise


def admin(port, path, timeout, data=None, status=200):
    conn, response = request(port, path, timeout, None if data is None else encode(data))
    with closing(conn), closing(response):
        raw = response.read()
        check(response.status == status, f"{path} returned HTTP {response.status}: {raw[:300]!r}")
        return json.loads(raw)


def replay(port, sid, window, label, body, variant, timeout, origin):
    started = time.perf_counter()
    result = {"label": label, "start_ms": round((started - origin) * 1000, 3), "input_bytes": len(body),
              "headers_ms": None, "first_sse_ms": None, "complete_ms": None, "local_ms": None}
    headers = {"x-bili-plugin": "zcode", "x-bili-plugin-agent": "main", "x-session-id": sid,
               "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": "conversation",
               "x-bili-plugin-context-window": str(window), "x-bench-variant": variant, "x-bench-label": label}
    try:
        conn, response = request(port, "/v1/responses", timeout, body, headers)
        result["headers_ms"] = ms(started)
        with closing(conn), closing(response):
            result["http_status"] = response.status
            check(response.status == 200, f"HTTP {response.status}: {response.read(240)!r}" if response.status != 200 else "")
            check(response.getheader("content-type", "").startswith("text/event-stream"), "expected an SSE response")
            text = []
            completed = False
            for line in response:
                if not line.startswith(b"data:"):
                    continue
                event = json.loads(line[5:])
                if event.get("type") == "response.output_text.delta" and event.get("delta"):
                    if result["first_sse_ms"] is None:
                        result["first_sse_ms"] = ms(started)
                    text.append(event["delta"])
                elif event.get("type") == "response.completed":
                    completed = event.get("response", {}).get("status") == "completed"
            result["complete_ms"] = ms(started)
            check(completed and "".join(text) == reply_text(label), "invalid or incomplete synthetic SSE reply")
    except TimeoutError:
        result["timeout"] = True
        result["elapsed_ms"] = ms(started)
    except (OSError, HTTPException, RuntimeError, ValueError) as error:
        result["error"] = str(error)
    return result


def health(port, timeout, origin, *, plugin_status=False):
    started = time.perf_counter()
    result = {"start_ms": round((started - origin) * 1000, 3), "complete_ms": None}
    try:
        if plugin_status:
            conn, response = request(port, PLUGIN_STATUS, timeout)
            with closing(conn), closing(response):
                result["http_status"] = response.status
                data = json.loads(response.read())
                check(response.status in (200, 404) and isinstance(data, dict) and isinstance(data.get("ok"), bool),
                      f"invalid ZCode plugin status (HTTP {response.status})")
                result["session_id"] = data.get("sessionId")
        else:
            check(admin(port, "/__bili/health", timeout)["ok"] is True, "unhealthy proxy")
        result["complete_ms"] = ms(started)
    except TimeoutError:
        result["timeout"] = True
        result["elapsed_ms"] = ms(started)
    except (OSError, HTTPException, RuntimeError, ValueError, KeyError) as error:
        result["error"] = str(error)
    return result


def within_budget(row, seconds):
    return (not row.get("timeout") and not row.get("error") and row["complete_ms"] is not None
            and row["complete_ms"] <= seconds * 1000)


def proxy_env(home, node, upstream_port):
    env = {key: os.environ[key] for key in ("SystemRoot", "WINDIR", "ComSpec") if key in os.environ}
    env.update({key: str(home) for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP", "TMPDIR")})
    for key in ("DATA", "STATE", "CONFIG", "CACHE"):
        env[f"XDG_{key}_HOME"] = str(home / key.lower())
    cache = home / "cache" / "billion-context"
    cache.mkdir(parents=True, exist_ok=True)
    # Nonempty costs are required for the startup registry loader to accept a fresh disk cache.
    (cache / "models-dev.json").write_bytes(encode({"models": {}, "costs": {f"fixture/{MODEL}": {"input": 1}}}))
    (home / "benchmark.json").write_text("{}", encoding="utf-8")
    origin = f"http://{LOOPBACK}:{upstream_port}"
    return {**env, "PATH": str(node.parent), "BILI_CONFIG_FILE": str(home / "benchmark.json"),
            "ACP_UPSTREAM": origin, "BILI_ANNOUNCEMENTS_URL": origin + "/fixture-notices",
            "BILI_SESSIONS_DIR": str(home / "sessions"), "BILI_STORAGE_BACKEND": "sqlite",
            "BILI_STORAGE_UNIFIED": "sqlite", "BILI_STORAGE_JSON_WRITER": "0", "BILI_PERSIST": "1",
            "BILI_ROLLOUT_EGRESS_PLANE": "0", "BILI_CHAIN_STAMP": "0", "ACP_PROMPT_CACHE_ROUTING": "off",
            "ACP_AUTO_UPDATE": "0", "ACP_AUTO_RESTART_ON_UPDATE": "0", "BILI_ADVISORY_CHECK": "0",
            "BILI_RELEASE_NOTES_CHECK": "0", "BILI_MITM": "0", "BILI_STRICT_PORT": "1",
            "BILI_ALLOW_PRIVATE_HTTP_PROVIDERS": "1", "ACP_LOG_FILE": "off"}


def socket_guard(port, upstream_port):
    # CLI builds can run background fetches. Block TCP before hostname resolution.
    js = f'''import net from "node:net";
const original = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args) {{
    const [options] = Array.isArray(args[0]) ? args[0] : net._normalizeArgs(args);
    if (options.host !== "{LOOPBACK}" || ![{port}, {upstream_port}].includes(Number(options.port))) {{
        throw new Error("benchmark blocked a non-fixture TCP connection");
    }}
    return original.apply(this, args);
}};'''
    return "--import=data:text/javascript;base64," + base64.b64encode(js.encode()).decode()


@contextmanager
def proxy(args, entry, home, upstream_port, seed_home=None):
    if seed_home is None:
        home.mkdir()
    elif seed_home == home:
        check((home / "sessions" / "index.db").is_file(), "restart home lacks the seeded database")
    else:
        shutil.copytree(seed_home, home)
    with socket.socket() as reserve:
        # CLI rejects --port 0. Probe only after this child announces its own bind.
        reserve.bind((LOOPBACK, 0))
        port = reserve.getsockname()[1]
    logfile = home.parent / f"{home.name}{'-restart' if seed_home == home else ''}.log"
    env = proxy_env(home, args.node, upstream_port)
    with logfile.open("wb") as output:
        child = subprocess.Popen([str(args.node), socket_guard(port, upstream_port), str(entry), "start",
                                  "--host", LOOPBACK, "--port", str(port), "--no-auto-update"],
                                 env=env, cwd=home, stdout=output, stderr=subprocess.STDOUT)
    ready = False
    try:
        until = time.monotonic() + args.startup_timeout
        while child.poll() is None and time.monotonic() < until:
            if f"listening on http://{LOOPBACK}:{port}" in logfile.read_text(encoding="utf-8", errors="replace"):
                try:
                    info = admin(port, "/__bili/health", 1)
                    check(info.get("pid") == child.pid and info.get("ok") is True, "health owner does not match spawned proxy")
                    ready = True
                    break
                except (OSError, HTTPException):
                    pass
            time.sleep(0.05)
        check(ready, f"{home.name} did not start: {logfile.read_text(encoding='utf-8', errors='replace')[-2200:]}")
        yield port, info, logfile
        if child.poll() is not None:
            tail = logfile.read_text(encoding="utf-8", errors="replace")[-4800:]
            raise RuntimeError(f"{home.name} exited during the run (exit {child.returncode}): {tail}")
    finally:
        shutdown_error = None
        if ready and child.poll() is None:
            try:
                # Let the normal 500 ms session debounce settle before Windows process exit.
                time.sleep(0.75)
                admin(port, "/__bili/shutdown", 5, {}, status=202)
                child.wait(timeout=20)
            except (OSError, HTTPException, RuntimeError, subprocess.TimeoutExpired) as error:
                shutdown_error = str(error)
        if child.poll() is None:
            child.kill()
            child.wait()
        if sys.exc_info()[0] is None:
            check(shutdown_error is None and child.returncode == 0,
                  f"{home.name} shutdown failed (exit {child.returncode}, {shutdown_error}): "
                  f"{logfile.read_text(encoding='utf-8', errors='replace')[-1800:]}")


def register(port, sid, timeout):
    result = admin(port, "/__bili/plugin/register", timeout, {"conversationId": sid, "agent": "zcode", "identity": True})
    check(result.get("ok") is True, "ZCode plugin registration failed")


def fold(port, fixture, timeout, *, summary=None):
    def tool(name, arguments):
        return admin(port, "/__bili/plugin/tool", timeout, {"conversationId": fixture.sid,
            "nativeCaller": True, "tool": name, "args": arguments, "toolCallId": f"call_bench_{name}_{fixture.case}"})

    status = tool("acp_status", {"scope": "uncompressed", "view": "ranges", "sort": "time",
                                 "limit": fixture.count + 4})["result"]
    ranges = [match for match in RANGE.finditer(status) if "not foldable" not in match[0]]
    check(ranges, f"case {fixture.case} offered no foldable refs: {status[-700:]}")
    # Rows can be individual turns. Span adjacent turns with one fold and leave a live tail.
    first, last = ranges[0][1], ranges[len(ranges) * 9 // 10][2]
    fold_summary = summary_text(fixture.case) if summary is None else summary
    result = tool("compress", {"content": f"{first}–{last} Completed fixture history\n{fold_summary}"})
    check(result.get("outcome") == "applied", f"case {fixture.case} fold {first}–{last} failed: {str(result)[:650]}")
    return first, last


def sqlite_state(home, fixtures, checkpoint=False, *, short_sids=()):
    database = home / "sessions" / "index.db"
    with closing(sqlite3.connect(database.as_uri() + ("?mode=rw" if checkpoint else "?mode=ro"), uri=True)) as conn:
        if checkpoint:
            check(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0, "seed WAL checkpoint failed")
        integrity = conn.execute("PRAGMA quick_check(1)").fetchone()[0]
        check(integrity == "ok", f"SQLite integrity check failed: {integrity}")
        foreign_key_errors = len(conn.execute("PRAGMA foreign_key_check").fetchall())
        refcount_errors = conn.execute("""
            WITH owners(hash) AS (
                SELECT content_hash FROM messages
                UNION ALL SELECT summary_hash FROM blocks
                UNION ALL SELECT one_hash FROM blocks WHERE one_hash IS NOT NULL
                UNION ALL SELECT state_hash FROM checkpoints
                UNION ALL SELECT content_hash FROM ccr_entries
                UNION ALL SELECT orig_hash FROM ccr_entries WHERE orig_hash IS NOT NULL
                UNION ALL SELECT media_hash FROM message_media
            ), counts AS (SELECT hash, count(*) AS refs FROM owners GROUP BY hash)
            SELECT count(*) FROM content AS c LEFT JOIN counts USING (hash)
            WHERE c.refcount <> coalesce(counts.refs, 0)
        """).fetchone()[0]
        check(foreign_key_errors == 0 and refcount_errors == 0,
              f"SQLite has {foreign_key_errors} foreign-key errors and {refcount_errors} refcount mismatches")
        state = {"schema": conn.execute("PRAGMA user_version").fetchone()[0], "quick_check": integrity,
                 "foreign_key_errors": foreign_key_errors, "refcount_errors": refcount_errors, "sessions": {}}
        for fixture in fixtures:
            rows = conn.execute("SELECT start_ref, end_ref, summary_hash FROM blocks "
                                "WHERE session_id=? AND active=1 ORDER BY ord", (fixture.sid,)).fetchall()
            count, live = conn.execute("SELECT count(*), count(*) FILTER (WHERE retired_at IS NULL) "
                                       "FROM messages WHERE session_id=?", (fixture.sid,)).fetchone()
            check(rows and count >= fixture.count, f"case {fixture.case} lacks persisted history or an active fold")
            state["sessions"][fixture.sid] = {"rows": count, "live_rows": live, "active_folds": [list(row) for row in rows]}
        if short_sids:
            owned = {sid for sid, in conn.execute("SELECT session_id FROM sessions UNION "
                                                  "SELECT session_id FROM messages UNION SELECT session_id FROM blocks")}
            expected = state["sessions"].keys() | set(short_sids)
            check(owned == expected, f"unexpected session ownership: missing {expected - owned}, extra {owned - expected}")
            state["short_sessions"] = {}
            for sid in short_sids:
                count, = conn.execute("SELECT count(*) FROM messages WHERE session_id=?", (sid,)).fetchone()
                check(count > 0, f"short session {sid} has no persisted history")
                state["short_sessions"][sid] = {"rows": count}
    return state


def drain(queue, captures, wait=0):
    while True:
        try:
            variant, label, result = queue.get(timeout=wait)
        except Empty:
            return
        captures.setdefault(variant, {}).setdefault(label, []).append(result)
        wait = 0


def run_round(args, variant, group, ports, turn):
    bodies = [(fixture, *fixture.replay(turn)) for fixture in group]
    gate = threading.Event()

    def long_replay(fixture, label, body):
        gate.wait()
        result = replay(ports[fixture.case], fixture.sid, args.context_window, label, body, variant, args.timeout, origin)
        return {**result, "case": fixture.case, "input_items": fixture.count + 6 + 2 * turn}

    def probe(port, index, fixture=None):
        gate.wait()
        time.sleep(max(0, origin + args.probe_delay + index * args.probe_interval - time.perf_counter()))
        if fixture is None:
            return health(port, args.probe_timeout, origin)
        label = f"bench-{fixture.case}-short-{turn}-{index}"
        body = body_prefix([message("user", label)]) + b"]}"
        result = replay(port, conversation_id(args.seed, label), args.context_window, label, body,
                        variant, args.probe_timeout, origin)
        return {**result, "case": fixture.case}

    case_ports = [ports[fixture.case] for fixture in group]
    unique_ports = list(dict.fromkeys(case_ports))
    # Fixed total probe load in four-way comparisons, even when cases share a worker.
    probe_ports = case_ports if args.four_concurrent else unique_ports
    workers = len(group) + args.probes * (len(group) + len(probe_ports))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        long_jobs = [pool.submit(long_replay, fixture, label, body) for fixture, label, body in bodies]
        short_jobs = [pool.submit(probe, ports[fixture.case], i, fixture) for fixture in group for i in range(args.probes)]
        health_jobs = [(unique_ports.index(port), pool.submit(probe, port, i)) for port in probe_ports
                       for i in range(args.probes)]
        origin = time.perf_counter()
        gate.set()
        return {"turn": turn, "warmup": turn < args.warmup,
                "long": [job.result() for job in long_jobs],
                "short": [job.result() for job in short_jobs],
                "health": [dict(job.result(), worker=number) for number, job in health_jobs]}


def run_single_round(args, variant, fixtures, port, short_sids, turn, phase):
    bodies = [(fixture, *fixture.replay(turn)) for fixture in fixtures]
    shorts = [(sid, delay, *short_request(turn + 1, index))
              for index, (sid, delay) in enumerate(zip(short_sids, SHORT_DELAYS, strict=True), start=1)]
    origin = None
    stop = threading.Event()

    def release():
        nonlocal origin
        origin = time.perf_counter()

    gate = threading.Barrier(len(bodies) + len(shorts) + 3, action=release, timeout=args.startup_timeout)

    def at(delay, call, *args):
        gate.wait()
        time.sleep(max(0, origin + delay - time.perf_counter()))
        return dict(call(*args, origin), target_start_ms=delay * 1000)

    def send(sid, label, body, timeout, started):
        return dict(replay(port, sid, args.context_window, label, body, variant, timeout, started), session_id=sid)

    def watch_status():
        gate.wait()
        rows = []
        while not stop.is_set():
            started = time.perf_counter()
            rows.append(health(port, PLUGIN_STATUS_TIMEOUT, origin, plugin_status=True))
            stop.wait(max(0, started + .25 - time.perf_counter()))
        return rows

    with ThreadPoolExecutor(max_workers=gate.parties - 1) as pool:
        long_jobs = [pool.submit(at, 0, send, fixture.sid, label, body, args.timeout) for fixture, label, body in bodies]
        short_jobs = [pool.submit(at, delay, send, sid, label, body, args.probe_timeout) for sid, delay, label, body in shorts]
        health_job = pool.submit(at, SHORT_DELAYS[0], health, port, args.probe_timeout)
        status_job = pool.submit(watch_status)
        gate.wait()
        try:
            long = [dict(job.result(), case=fixture.case, input_items=fixture.count + 6 + 2 * turn)
                    for job, fixture in zip(long_jobs, fixtures, strict=True)]
            short = [job.result() for job in short_jobs]
            probe = health_job.result()
        finally:
            stop.set()
        return {"turn": turn, "phase": phase, "warmup": phase == "warmup", "long": long,
                "short": short, "health": [probe], "plugin_status": status_job.result()}


def metrics(rows):
    result = {"attempts": len(rows), "timeouts": sum(bool(row.get("timeout")) for row in rows),
              "errors": sum("error" in row for row in rows)}
    for field in ("headers_ms", "first_sse_ms", "complete_ms", "local_ms"):
        if not any(field in row for row in rows):
            continue
        values = sorted(row[field] for row in rows if row.get(field) is not None)
        result[field] = {"n": len(values), **({"p50": values[math.ceil(len(values) * .5) - 1],
                                               "p95": values[math.ceil(len(values) * .95) - 1]} if values else {})}
    return result


def run_variant(args, name, fixtures, root, seed_home, upstream_port, queue, captures, short_sids=()):
    entry = args.baseline if name == "baseline-single" else args.candidate
    worker_count = min(VARIANTS[name], len(fixtures))
    rounds = []
    workers = []
    local = {}
    restart = None
    restart_log = ""
    with ExitStack() as stack:
        ports = {}
        for number in range(worker_count):
            assigned = fixtures[number::worker_count]
            home = root / f"{name}-{number}"
            port, info, logfile = stack.enter_context(proxy(args, entry, home, upstream_port, seed_home))
            workers.append((home, info, logfile, assigned))
            for fixture in assigned:
                ports[fixture.case] = port
                register(port, fixture.sid, args.timeout)
        if short_sids:
            phases = ["cold"] + ["warmup"] * args.warmup + ["sample"] * args.samples
            for turn, phase in enumerate(phases):
                rounds.append(run_single_round(args, name, fixtures, port, short_sids, turn, phase))
                drain(queue, captures)
        else:
            remainder = len(fixtures) % 2
            groups = [fixtures] if args.four_concurrent else (
                ([fixtures[:1]] if remainder else []) + [fixtures[i:i + 2] for i in range(remainder, len(fixtures), 2)])
            for group in groups:
                for turn in range(args.warmup + args.samples):
                    rounds.append(run_round(args, name, group, ports, turn))
                    drain(queue, captures)
    if args.restart:
        home, previous_info, _, _ = workers[0]
        before = sqlite_state(home, fixtures, checkpoint=True, short_sids=short_sids)
        with proxy(args, entry, home, upstream_port, seed_home=home) as (port, info, logfile):
            for fixture in fixtures:
                register(port, fixture.sid, args.timeout)
            rounds.append(run_single_round(args, name, fixtures, port, short_sids, len(rounds), "restart"))
        restart_log = logfile.read_text(encoding="utf-8", errors="replace")
        restart = {"before_pid": previous_info["pid"], "pid": info["pid"],
                   "before_rows": {sid: state["rows"] for sid, state in before["sessions"].items()}}
    storage = []
    for home, info, logfile, assigned in workers:
        log = logfile.read_text(encoding="utf-8", errors="replace") + restart_log
        cases = {fixture.sid: fixture.case for fixture in assigned}
        local.update({(sid, int(count)): int(duration) for sid, count, duration in LOCAL.findall(log) if sid in cases})
        slow_ingests = [{"case": cases[sid], "path": path, "ms": int(duration)}
                        for sid, path, duration in SLOW_INGEST.findall(log) if sid in cases]
        state = sqlite_state(home, assigned, short_sids=short_sids)
        storage.append({"version": info.get("version"), "commit": info.get("commit"), "cases": list(cases.values()),
                        "sqlite": state, "slow_ingests": slow_ingests})
        check("benchmark blocked a non-fixture TCP connection" not in log, f"{home.name} attempted an unexpected TCP connection")
    if restart is not None:
        after = storage[0]["sqlite"]
        restart["after_rows"] = {sid: state["rows"] for sid, state in after["sessions"].items()}
        check(after["schema"] == before["schema"] and all(
            state["rows"] > before["sessions"][sid]["rows"]
            and state["active_folds"] == before["sessions"][sid]["active_folds"]
            for sid, state in after["sessions"].items()), "restart did not append the long histories with their original folds")
    drain(queue, captures, wait=0.2)
    for row in rounds:
        for sample in row["long"]:
            sample["local_ms"] = local.get((fixtures[sample["case"]].sid, sample["input_items"]))
        for sample in row["long"] + row["short"]:
            seen = captures.get(name, {}).get(sample["label"], [])
            sample["upstream"] = seen
            if len(seen) != 1 or "error" in seen[0]:
                if not sample.get("timeout") or seen:
                    sample["error"] = f"expected one validated upstream request, got {seen}"
        if short_sids:
            row["short_health_pass"] = all(within_budget(sample, args.probe_timeout) for sample in row["short"] + row["health"])
            row["plugin_status_pass"] = bool(row["plugin_status"]) and all(
                within_budget(sample, PLUGIN_STATUS_TIMEOUT) for sample in row["plugin_status"])
    measured = [row for row in rounds if not row["warmup"] and row.get("phase", "sample") == "sample"]
    kinds = ("long", "short", "health", "plugin_status") if short_sids else ("long", "short", "health")
    stats = {kind: metrics([sample for row in measured for sample in row[kind]]) for kind in kinds}
    by_case = {str(f.case): metrics([sample for row in measured for sample in row["long"] if sample["case"] == f.case])
               for f in fixtures}
    result = {"workers": storage, "rounds": rounds, "metrics": stats, "long_by_case": by_case}
    if short_sids:
        result["gate_pass"] = all(row["short_health_pass"] and row["plugin_status_pass"] for row in rounds)
        result["restart"] = restart
    return result


def compare(variants):
    samples = {name: {sample["label"]: sample for row in result["rounds"]
                      for kind in ("long", "short") for sample in row[kind]}
               for name, result in variants.items()}
    reference = next(iter(samples))
    result = {}
    for variant in list(samples)[1:]:
        left, right = samples[reference], samples[variant]
        result[variant] = comparison = {"reference": reference, "matched": 0, "missing_or_invalid": [],
                                        "unobserved_timeouts": [], "different": {}}
        for label in sorted(left.keys() | right.keys()):
            pair = [side.get(label, {}) for side in (left, right)]
            upstream = [sample.get("upstream", []) for sample in pair]
            hashes = [rows[0].get("normalized_sha256") if len(rows) == 1 else None for rows in upstream]
            missing = [(sample, rows) for sample, rows, value in zip(pair, upstream, hashes) if value is None]
            if missing:
                allowance = all(sample.get("timeout") and not rows and "-short-" in label for sample, rows in missing)
                comparison["unobserved_timeouts" if allowance else "missing_or_invalid"].append(label)
            elif hashes[0] == hashes[1]:
                comparison["matched"] += 1
            else:
                comparison["different"][label] = hashes
    return result


def case_arg(value):
    try:
        mib, count = value.split(":")
        mib, count = float(mib), int(count)
        if math.isfinite(mib) and mib > 0 and count >= 100:
            return mib, count
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected MiB:MESSAGES with at least 100 messages")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True, help="baseline package's dist/index.js")
    parser.add_argument("--candidate", type=Path, help="candidate package's dist/index.js")
    parser.add_argument("--node", default="node", help="Node.js executable (24 recommended)")
    parser.add_argument("--case", action="append", type=case_arg, help="repeat MiB:MESSAGES to override the default cases")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--four-concurrent", action="store_true",
                      help="replay four cases together (default 16, 25, 25, 16 MiB) and include the four-process variant")
    mode.add_argument("--single-instance", action="store_true",
                      help="replay three cases together (default 16, 25, 16 MiB) on one ordinary bili start per variant")
    parser.add_argument("--restart", action="store_true", help="restart each single-instance variant and continue its SQLite histories")
    parser.add_argument("--variant", action="append", choices=VARIANTS, help="repeat to select proxy variants")
    parser.add_argument("--samples", type=int, default=3, help="measured turns per case and variant (default 3)")
    parser.add_argument("--warmup", type=int, default=1, help="warmup turns per case and variant (default 1)")
    parser.add_argument("--probes", type=int, default=3, help="legacy short and health probe count (default 3)")
    parser.add_argument("--probe-delay", type=float, default=.05, help="seconds before the first legacy probe")
    parser.add_argument("--probe-interval", type=float, default=.15, help="seconds between legacy probes")
    parser.add_argument("--probe-timeout", type=float, help="short and health budget in seconds (single instance 7, legacy 2)")
    parser.add_argument("--timeout", type=float, default=90, help="long-request socket timeout in seconds")
    parser.add_argument("--startup-timeout", type=float, default=25, help="startup deadline in seconds")
    parser.add_argument("--context-window", type=int, default=922000, help="mock model replay context window in tokens")
    parser.add_argument("--sse-delay", type=float, help="mock delay before the first text delta (single instance .20 s, legacy .01 s)")
    parser.add_argument("--seed", help="namespace for deterministic synthetic session UUIDs")
    args = parser.parse_args()
    if args.probe_timeout is None:
        args.probe_timeout = 7 if args.single_instance else 2
    if args.sse_delay is None:
        args.sse_delay = .20 if args.single_instance else .01
    if args.seed is None:
        args.seed = "zcode-session-pool-v1" if args.single_instance else "zcode-long-resend-v1"
    cases = args.case or (SINGLE_CASES if args.single_instance else FOUR_CASES if args.four_concurrent else DEFAULT_CASES)
    max_workers = 1 if args.single_instance else 4 if args.four_concurrent else 2
    default_variants = [name for name, count in VARIANTS.items() if count <= max_workers
                        and (args.candidate is not None or name == "baseline-single")]
    variants = list(dict.fromkeys(args.variant or default_variants))
    if args.single_instance and (len(cases) != 3 or any(VARIANTS[name] != 1 for name in variants)):
        parser.error("--single-instance requires three cases and single-process variants")
    if args.restart and not args.single_instance:
        parser.error("--restart requires --single-instance")
    if args.four_concurrent and len(cases) != 4:
        parser.error("--four-concurrent requires exactly four cases")
    if "candidate-quad" in variants and not args.four_concurrent:
        parser.error("candidate-quad requires --four-concurrent")
    if args.candidate is None and any(name != "baseline-single" for name in variants):
        parser.error("--candidate is required for candidate variants")
    if args.samples < 1 or args.context_window < 10000 or min(args.warmup, args.probes) < 0:
        parser.error("use at least one sample and a context window of at least 10000 tokens")
    seconds = [args.timeout, args.probe_timeout, args.startup_timeout, args.probe_delay, args.probe_interval, args.sse_delay]
    if not all(math.isfinite(value) for value in seconds) or min(seconds[:3]) <= 0 or min(seconds[3:]) < 0:
        parser.error("timeouts must be finite and positive, delays and intervals finite and nonnegative")
    node = shutil.which(args.node)
    if node is None:
        parser.error(f"Node executable not found: {args.node}")
    args.node = Path(node).resolve()
    for name in ("baseline", "candidate"):
        entry = getattr(args, name)
        if entry is not None:
            if not entry.is_file():
                parser.error(f"{name} entry not found: {entry}")
            setattr(args, name, entry.resolve())

    captures = {}
    report = {"settings": vars(args).copy(), "fixtures": [], "variants": {}, "variant_errors": {},
              "normalization": "Canonical JSON key order. ACP tag timestamps reflect processing time and are replaced. All refs and IDs are retained. Chain stamping is disabled."}
    try:
        fixtures = [Fixture(i, mib, count, args.context_window, args.seed)
                    for i, (mib, count) in enumerate(cases)]
        short_sids = ()
        if args.single_instance:
            short_sids = tuple(conversation_id(args.seed, name) for name in ("persisted-short", "persisted-short-2"))
            report["short_session_ids"] = short_sids
            report["plugin_status_probe"] = {"path": PLUGIN_STATUS, "budget_seconds": PLUGIN_STATUS_TIMEOUT}
        with TemporaryDirectory(prefix="bili-zcode-resend-") as temporary, upstream(args) as (upstream_port, queue):
            root = Path(temporary).resolve()
            seed_home = root / "seed"
            with proxy(args, args.baseline, seed_home, upstream_port) as (port, _, logfile):
                def write_seed(sid, window, label, body):
                    register(port, sid, args.timeout)
                    row = replay(port, sid, window, label, body, "seed", args.timeout, time.perf_counter())
                    drain(queue, captures, wait=0.2)
                    seen = captures.get("seed", {}).get(label, [])
                    check(row.get("complete_ms") is not None and "error" not in row and len(seen) == 1 and "error" not in seen[0],
                          f"seeding {label} failed: {row}, upstream={seen}")
                    return row

                for fixture in fixtures:
                    row = write_seed(fixture.sid, fixture.seed_window, fixture.seed_label, fixture.prefix + b"]}")
                    refs = fold(port, fixture, args.timeout)
                    report["fixtures"].append({"case": fixture.case, "session_id": fixture.sid, "target_mib": fixture.target_mib,
                        "seed_items": fixture.count + 4, "seed_bytes": row["input_bytes"], "seed_window": fixture.seed_window,
                        "folded_refs": refs, "summary_sha256": sha256(summary_text(fixture.case).encode()).hexdigest()})
                    print(f"Seeded case {fixture.case}: {row['input_bytes'] / MIB:.3f} MiB, refs {refs}", file=sys.stderr, flush=True)
                for index, sid in enumerate(short_sids):
                    write_seed(sid, args.context_window, *short_request(0, index))
            check("benchmark blocked a non-fixture TCP connection" not in logfile.read_text(encoding="utf-8", errors="replace"),
                  "seeding attempted an unexpected TCP connection")
            report["seed_sqlite"] = sqlite_state(seed_home, fixtures, checkpoint=True, short_sids=short_sids)
            for variant in variants:
                print(f"Replaying {variant}", file=sys.stderr, flush=True)
                try:
                    report["variants"][variant] = run_variant(args, variant, fixtures, root, seed_home, upstream_port,
                                                              queue, captures, short_sids)
                except (OSError, HTTPException, RuntimeError, sqlite3.Error, ValueError) as error:
                    report["variant_errors"][variant] = str(error)
                    print(f"{variant} failed: {str(error).splitlines()[0]}", file=sys.stderr, flush=True)
            report["upstream_comparison"] = compare(report["variants"]) if report["variants"] else {}
            seed_state = report["seed_sqlite"]
            report["ok"] = not report["variant_errors"] and all(
                all(worker["sqlite"]["schema"] == seed_state["schema"]
                    and all(state["active_folds"] == seed_state["sessions"][sid]["active_folds"]
                            for sid, state in worker["sqlite"]["sessions"].items())
                    for worker in variant["workers"])
                and all(not sample.get("timeout") and not sample.get("error") and sample["local_ms"] is not None
                        for row in variant["rounds"] for sample in row["long"])
                and all(not sample.get("error") for row in variant["rounds"] for kind in ("short", "health") for sample in row[kind])
                for variant in report["variants"].values()
            ) and all(not row["different"] and not row["missing_or_invalid"] for row in report["upstream_comparison"].values())
            if args.single_instance:
                gated = "candidate-single" if "candidate-single" in variants else "baseline-single"
                report["gated_variant"] = gated
                report["gate_pass"] = report["variants"].get(gated, {}).get("gate_pass", False)
                report["ok"] = report["ok"] and report["gate_pass"]
    except (OSError, HTTPException, RuntimeError, sqlite3.Error, ValueError) as error:
        report["error"] = str(error)
        report["ok"] = False
    print(json.dumps(report, default=str, indent=2, ensure_ascii=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
