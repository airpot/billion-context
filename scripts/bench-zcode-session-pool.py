#!/usr/bin/env python3
"""Benchmark a two-shard bili gateway against one backend or a reference gateway."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from contextvars import ContextVar
from http.client import HTTPException
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time

# Windows spawn reloads this file before unpickling the sibling's upstream target.
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location(
    "bench_zcode_long_resend", Path(__file__).with_name("bench-zcode-long-resend.py"))
resend = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = resend
spec.loader.exec_module(resend)

SENTINEL = "/__bili/plugin/status?conversationId=zcode&fallback=latest"
POOL_STATUS = "/__bili/pool/status"
SHARD_HEADER = "x-bili-pool-shard"
TIMING_FIELDS = {"queue_ms": None, "admission_reason": None, "backend_local_ms": None}
PROBE_ERRORS = (OSError, HTTPException, RuntimeError, ValueError)
request = resend.request
route = ContextVar("route", default=None)


def pool_timing(header):
    timings = TIMING_FIELDS.copy()
    # Split on commas and semicolons only outside quoted parameter values.
    for metric in re.findall(r'(?:[^,\"]|\"(?:[^\"\\]|\\.)*\")+', header):
        name, _, parameters = metric.strip().partition(";")
        name = name.strip().lower()
        if name not in ("bili-pool-queue", "bili-pool-local"):
            continue
        for param in re.findall(r'(?:[^;\"]|\"(?:[^\"\\]|\\.)*\")+', parameters):
            key, sep, value = param.partition("=")
            if not sep:
                continue
            key = key.strip().lower()
            value = value.strip()
            if value.startswith('"') and value.endswith('"'):
                value = re.sub(r"\\(.)", r"\1", value[1:-1])
            if key == "dur":
                try:
                    duration = float(value)
                except ValueError:
                    continue
                if math.isfinite(duration) and duration >= 0:
                    field = "queue_ms" if name == "bili-pool-queue" else "backend_local_ms"
                    timings[field] = duration
            elif key == "desc" and name == "bili-pool-queue":
                timings["admission_reason"] = value
    return timings


def routed_request(port, path, timeout, body=None, headers=None):
    conn, response = request(port, path, timeout, body, headers)
    observed = route.get()
    if observed is not None:
        if "queue_ms" in observed:
            observed.update(pool_timing(response.getheader("Server-Timing", "")))
        expected = observed.get("expected_shard")
        if expected is not None:
            observed["shard"] = response.getheader(SHARD_HEADER)
            if observed["shard"] != expected:
                observed["http_status"] = response.status
                response.close()
                conn.close()
                raise RuntimeError(f"{path}: HTTP {observed['http_status']}, shard {observed['shard']!r}, "
                                   f"expected {expected!r}")
    return conn, response


resend.request = routed_request


@contextmanager
def expect_shard(shard, *, timing=False):
    observed = {"expected_shard": shard} if shard else {}
    if timing:
        observed.update(TIMING_FIELDS)
    token = route.set(observed or None)
    try:
        yield observed
    finally:
        route.reset(token)


@contextmanager
def gateway(args, bundle, root, ports, routes, *, restart=False):
    routes_file = root / "routes.json"
    if restart:
        resend.check(json.loads(routes_file.read_bytes()) == routes, "restart map does not match committed ownership")
    else:
        root.mkdir()
        routes_file.write_bytes(resend.encode(routes))
    config = root / "config.json"
    config.write_bytes(resend.encode({"port": 0, "shards": [{"id": name, "port": port} for name, port in ports.items()],
        "routesFile": str(routes_file), "heavyBytes": 64 * 1024 if args.size_mini else 8388608,
        "maxQueued": 32, "maxQueuedBytes": 268435456, "queueTimeoutMs": 30000}))
    env = {key: os.environ[key] for key in ("SystemRoot", "WINDIR", "ComSpec") if key in os.environ}
    env.update({key: str(root) for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP")})
    env["PATH"] = str(args.node.parent)
    logfile = root / "gateway.log"
    with logfile.open("wb") as log:
        child = subprocess.Popen([str(args.node), resend.socket_guard(*ports.values()), str(bundle), str(config)],
                                 cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + args.startup_timeout
        while child.poll() is None and time.monotonic() < deadline:
            text = logfile.read_text(encoding="utf-8", errors="replace")
            match = re.search(r"bili session pool listening on http://127\.0\.0\.1:(\d+)", text)
            if match:
                port = int(match[1])
                try:
                    info = resend.admin(port, "/__bili/health", 1)
                except PROBE_ERRORS:
                    time.sleep(.05)
                    continue
                resend.check(info.get("ok") is True and info.get("pid") == child.pid, "gateway health PID mismatch")
                break
            time.sleep(.05)
        else:
            raise RuntimeError(f"gateway did not start: {logfile.read_text(encoding='utf-8', errors='replace')[-2200:]}")
        yield port, info
        resend.check(child.poll() is None, f"gateway exited with code {child.returncode}")
        resend.check(json.loads(routes_file.read_bytes()) == routes, "gateway changed preassigned session ownership")
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def replay(args, port, variant, sid, label, body, origin, *, timeout=None, window=None, shard=None):
    with expect_shard(shard, timing=True) as observed:
        row = resend.replay(port, sid, window or args.context_window, label, body,
                            variant, timeout or args.timeout, origin)
    return dict(row, **observed, session_id=sid)


def short_body(label):
    return resend.body_prefix([resend.message("user", label)]) + b"]}"


def capture(captures, variant, row):
    seen = captures.get(variant, {}).get(row["label"], [])
    row["upstream"] = seen
    if len(seen) != 1 or "error" in seen[0]:
        if not row.get("timeout") or seen:
            row.setdefault("error", f"expected one validated upstream request, got {seen}")


def storage(home, fixtures, short_sids, *, checkpoint=False):
    state = resend.sqlite_state(home, fixtures, checkpoint=checkpoint)
    expected = {fixture.sid for fixture in fixtures} | set(short_sids)
    database = home / "sessions" / "index.db"
    short_sessions = []
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as conn:
        for sid in short_sids:
            rows, = conn.execute("SELECT count(*) FROM messages WHERE session_id=?", (sid,)).fetchone()
            resend.check(rows > 0, f"short session {sid} has no persisted history")
            short_sessions.append({"session_id": sid, "rows": rows})
        owned = {sid for sid, in conn.execute("SELECT session_id FROM sessions UNION "
                 "SELECT session_id FROM messages UNION SELECT session_id FROM blocks")}
    resend.check(owned == expected, f"{home.name}: unexpected ownership, missing {expected - owned}, extra {owned - expected}")
    if short_sessions:
        state["short"] = short_sessions[0]
        state["short_sessions"] = short_sessions
    return dict(state, owned=sorted(owned))


def seed(args, variant, home, fixtures, short_sids, upstream_port, queue, captures):
    with resend.proxy(args, args.entry, home, upstream_port) as (port, _, _):
        def send(sid, label, body, window):
            row = replay(args, port, variant, sid, label, body, time.perf_counter(), window=window)
            resend.drain(queue, captures, wait=.2)
            capture(captures, variant, row)
            resend.check(row["complete_ms"] is not None and "error" not in row, f"seeding {label} failed: {row}")

        for fixture in fixtures:
            resend.register(port, fixture.sid, args.timeout)
            send(fixture.sid, fixture.seed_label, fixture.prefix + b"]}", fixture.seed_window)
            resend.fold(port, fixture, args.timeout)
        for i, sid in enumerate(short_sids):
            resend.register(port, sid, args.timeout)
            label = f"bench-3-short-0-{i}"
            send(sid, label, short_body(label), args.context_window)
    return storage(home, fixtures, short_sids, checkpoint=True)


def probe_json(port, path, timeout, origin):
    start = time.perf_counter()
    row = {"start_ms": round((start - origin) * 1000, 3), "complete_ms": None}
    try:
        conn, response = request(port, path, timeout)
        with closing(conn), closing(response):
            row["http_status"] = response.status
            row["shard"] = response.getheader(SHARD_HEADER)
            data = json.loads(response.read())
            if path == SENTINEL:
                resend.check(response.status < 500 and isinstance(data, dict) and "ok" in data,
                             f"invalid ZCode health status (HTTP {response.status})")
                row["session_id"] = data.get("sessionId")
            else:
                resend.check(response.status == 200, f"{path} returned HTTP {response.status}")
                row["snapshot"] = data
            row["complete_ms"] = resend.ms(start)
    except TimeoutError:
        row["timeout"] = True
    except PROBE_ERRORS as error:
        row["error"] = str(error)
    return row


def sentinel(port, origin, stop):
    rows = []
    while not stop.is_set():
        start = time.perf_counter()
        rows.append(probe_json(port, SENTINEL, 2, origin))
        stop.wait(max(0, start + .25 - time.perf_counter()))
    return rows


def run_round(args, name, port, fixtures, routes, short_sids, turn, phase, origin):
    bodies = [(fixture, *fixture.replay(turn)) for fixture in fixtures]
    shorts = []
    for i, (sid, delay) in enumerate(zip(short_sids, (.05, .20), strict=True), start=1):
        label = f"bench-3-short-{turn + 1}-{i}"
        shorts.append((sid, delay, label, short_body(label)))
    start = threading.Event()

    def at(delay, call, *positional, **keywords):
        start.wait()
        time.sleep(max(0, started + delay - time.perf_counter()))
        return call(*positional, **keywords)

    with ThreadPoolExecutor(max_workers=len(bodies) + len(shorts) + 3) as pool:
        jobs = {"long": [pool.submit(at, 0, replay, args, port, name, fixture.sid, label, body,
                                     origin, shard=routes.get(fixture.sid)) for fixture, label, body in bodies],
                "health": [pool.submit(at, .05, resend.health, port, args.probe_timeout, origin)],
                "short": [pool.submit(at, delay, replay, args, port, name, sid, label, body,
                                       origin, timeout=args.probe_timeout, shard=routes.get(sid))
                          for sid, delay, label, body in shorts], "snapshots": []}
        if routes:
            jobs["snapshots"] = [pool.submit(at, delay, probe_json, port, POOL_STATUS, 2, origin)
                                 for delay in (.02, .16)]

        started = time.perf_counter()
        start.set()
        row = {kind: [job.result() for job in group] for kind, group in jobs.items()}
        if routes:
            row["snapshots"].append(probe_json(port, POOL_STATUS, 2, origin))
        return dict(row, turn=turn, phase=phase, warmup=phase == "warmup")


def explicit_routes(port, routes, timeout):
    for sid, shard in routes.items():
        with expect_shard(shard):
            resend.register(port, sid, timeout)
            state = resend.admin(port, f"/__bili/plugin/status?conversationId={sid}", timeout)
            resend.check(state.get("ok") is True and state.get("sessionId") == sid, f"wrong explicit status for {sid}")
            reply = resend.admin(port, "/__bili/plugin/tool", timeout, {"conversationId": sid,
                "nativeCaller": True, "tool": "acp_status", "args": {"scope": "uncompressed", "limit": 1}})
            resend.check(reply.get("ok") is True and reply.get("conversationId") == sid
                         and reply.get("tool") == "acp_status" and isinstance(reply.get("result"), str),
                         f"explicit tool failed for {sid}: {str(reply)[:400]}")


def within(row, budget):
    return (not row.get("timeout") and "error" not in row and row["complete_ms"] is not None
            and row["complete_ms"] <= budget * 1000)


def restart_pool(args, bundle, name, root, groups, routes, short_sids, turn, upstream_port, queue, captures, previous):
    variant = f"{name}-restart"
    fixture = groups["a"][0]
    compressed = groups["b"][0]
    summary = ("Restarted gateway MCP compression fixture. The replayed build checks completed, "
               "and the retained tool results confirmed the expected synthetic file lookups.")
    with ExitStack() as stack:
        ports = {shard: stack.enter_context(resend.proxy(args, args.entry, root / shard, upstream_port,
                                                       seed_home=root / shard))[0] for shard in groups}
        port, _ = stack.enter_context(gateway(args, bundle, root / "gateway", ports, routes, restart=True))
        manifest = resend.admin(port, "/__bili/plugin/manifest", 2)
        resend.check(isinstance(manifest, dict) and manifest.get("tools"), "restarted gateway did not serve the MCP manifest")
        label, body = fixture.replay(turn)
        row = replay(args, port, variant, fixture.sid, label, body, time.perf_counter(), shard="a")
        resend.drain(queue, captures, wait=.2)
        capture(captures, variant, row)
        resend.check(within(row, args.timeout), "restarted pool could not continue the original long session")
        explicit_routes(port, routes, args.timeout)
        label, body = compressed.replay(turn)
        resumed = replay(args, port, variant, compressed.sid, label, body, time.perf_counter(), shard="b")
        resend.drain(queue, captures, wait=.2)
        capture(captures, variant, resumed)
        resend.check(within(resumed, args.timeout), "the compression session did not resume on its shard")
        with expect_shard("b") as observed:
            resend.fold(port, compressed, args.timeout, summary=summary)
        resend.check(observed.get("shard") == "b", "MCP compress did not reach the owning shard")
    storage(root / "b", groups["b"], (), checkpoint=True)
    database = root / "b" / "sessions" / "index.db"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as conn:
        stored = conn.execute("SELECT payload_json FROM blocks WHERE session_id=? AND active=1",
                              (compressed.sid,)).fetchall()
    resend.check(any(summary in json.loads(payload).get("summary", "") for payload, in stored),
                 "MCP compression was not persisted on the owning shard")
    state = storage(root / "a", groups["a"], short_sids, checkpoint=True)
    before = previous["sessions"][fixture.sid]
    after = state["sessions"][fixture.sid]
    resend.check(after["rows"] > before["rows"] and after["active_folds"] == before["active_folds"],
                 "original shard did not preserve the fold and append the restarted turn")
    return {"ok": True, "old_rows": before["rows"], "new_rows": after["rows"], "sample": row,
            "quick_check": state["quick_check"], "refcount_errors": state["refcount_errors"],
            "mcp_compress_shard": observed["shard"], "mcp_compress_persisted": True,
            "mcp_compress_sample": resumed}


def copy_synthetic_shard(args, seed_home, shard_home, exclude, upstream_port):
    shutil.copytree(seed_home, shard_home)
    env = resend.proxy_env(shard_home, args.node, upstream_port)
    for sid in exclude:
        command = [str(args.node), resend.socket_guard(upstream_port, upstream_port), str(args.entry),
                   "sessions", "rm", sid, "--no-vacuum"]
        result = subprocess.run(command, cwd=shard_home, env=env, capture_output=True, text=True,
                                encoding="utf-8", errors="replace", timeout=args.timeout)
        resend.check(result.returncode == 0, f"could not split synthetic session {sid}: {result.stderr[-800:]}")


def run_variant(args, name, bundle, root, fixtures, short_sids, upstream_port, queue, captures, common_seed):
    pooled = bundle is not None
    groups = {"a": fixtures[:2], "b": fixtures[2:]} if pooled else {"single": fixtures}
    routes = {fixture.sid: shard for shard, group in groups.items() for fixture in group} if pooled else {}
    if pooled:
        routes.update(dict.fromkeys(short_sids, "a"))
    workers, ports, seed_homes, logs = {}, {}, {}, {}
    all_ids = {fixture.sid for fixture in fixtures} | set(short_sids)
    for shard, group in groups.items():
        seed_home = root / f"seed-{shard}"
        owned_short = short_sids if shard != "b" else ()
        retained = {fixture.sid for fixture in group} | set(owned_short)
        copy_synthetic_shard(args, common_seed, seed_home, sorted(all_ids - retained), upstream_port)
        seed_homes[shard] = seed_home
        workers[shard] = {"seed_sqlite": storage(seed_home, group, owned_short, checkpoint=True)}
    with ExitStack() as stack:
        for shard, seed_home in seed_homes.items():
            port, info, logfile = stack.enter_context(resend.proxy(args, args.entry, root / shard, upstream_port, seed_home))
            ports[shard] = port
            logs[shard] = logfile
            workers[shard]["health"] = info
            shutil.rmtree(seed_home)
        port, info = (stack.enter_context(gateway(args, bundle, root / "gateway", ports, routes))
                      if pooled else (ports["single"], None))
        origin = time.perf_counter()
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            watch = pool.submit(sentinel, port, origin, stop)
            try:
                phases = ["cold"] + ["warmup"] * args.warmup + ["sample"] * args.samples
                rounds = [run_round(args, name, port, fixtures, routes, short_sids, turn, phase, origin)
                          for turn, phase in enumerate(phases)]
            finally:
                stop.set()
            zcode = watch.result()
        if pooled:
            explicit_routes(port, routes, args.timeout)
            final_snapshot = resend.admin(port, POOL_STATUS, args.probe_timeout)
        else:
            final_snapshot = None
    for shard, group in groups.items():
        final = storage(root / shard, group, short_sids if shard != "b" else ())
        initial = workers[shard]["seed_sqlite"]
        resend.check(final["schema"] == initial["schema"], f"{shard}: SQLite schema changed")
        for sid, session in final["sessions"].items():
            resend.check(session["active_folds"] == initial["sessions"][sid]["active_folds"], f"{sid}: active folds changed")
        workers[shard]["sqlite"] = final
        workers[shard]["stages"] = [json.loads(line.split("[bili-perf] ", 1)[1])
                                    for line in logs[shard].read_text(encoding="utf-8", errors="replace").splitlines()
                                    if "[bili-perf] " in line]
    resend.drain(queue, captures, wait=.2)
    previous_waits = 0
    for row in rounds:
        for sample in row["long"] + row["short"]:
            capture(captures, name, sample)
        row["gate_pass"] = all(within(sample, args.probe_timeout) for sample in row["short"] + row["health"])
        if row["snapshots"]:
            snapshot = row["snapshots"][-1].get("snapshot")
            waits = snapshot.get("waitedHeavy") if isinstance(snapshot, dict) else None
            if isinstance(waits, int) and previous_waits is not None:
                row["pool_waited_heavy_delta"] = waits - previous_waits
            previous_waits = waits
    metrics = {kind: resend.metrics([sample for row in rounds for sample in row[kind]])
               for kind in ("long", "short", "health")}
    zcode_gate = {**resend.metrics(zcode), "failed_budget": sum(not within(row, 2) for row in zcode)}
    restart = None
    if pooled and args.restart:
        restart = restart_pool(args, bundle, name, root, groups, routes, short_sids, len(rounds), upstream_port,
                               queue, captures, workers["a"]["sqlite"])
    return {"workers": workers, "gateway_health": info, "routes": routes, "pool_snapshot": final_snapshot,
            "rounds": rounds, "metrics": metrics, "gate_pass": all(row["gate_pass"] for row in rounds),
            "sentinel": {"budget_seconds": 2, "metrics": zcode_gate, "samples": zcode}, "restart": restart}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entry", type=Path, required=True, help="candidate backend's dist/index.js")
    parser.add_argument("--reference-entry", type=Path, help="backend used for the baseline arm and the common seed")
    parser.add_argument("--gateway", type=Path, required=True, help="candidate gateway bundle .mjs")
    parser.add_argument("--reference-gateway", type=Path, help="reference gateway bundle .mjs for the baseline arm")
    parser.add_argument("--reverse", action="store_true", help="run the candidate first and keep the same comparison base")
    parser.add_argument("--node", default="node", help="Node.js 24 executable")
    parser.add_argument("--samples", type=int, default=3, help="measured turns after the separately recorded cold turn")
    parser.add_argument("--warmup", type=int, default=1, help="warmup turns after the cold turn")
    parser.add_argument("--size-mini", action="store_true", help="use small fixtures and a 64 KiB heavy threshold")
    parser.add_argument("--restart", action="store_true", help="restart gateway and backends, then continue the same history")
    parser.add_argument("--probe-timeout", type=float, default=7, help="short/health gate in seconds")
    parser.set_defaults(context_window=922000, timeout=90, startup_timeout=25, sse_delay=.20)
    args = parser.parse_args()
    if args.samples < 1 or args.warmup < 0 or not math.isfinite(args.probe_timeout) or args.probe_timeout <= 0:
        parser.error("use at least one sample, nonnegative warmup, and a finite positive probe timeout")
    node = shutil.which(args.node)
    if node is None:
        parser.error(f"Node executable not found: {args.node}")
    args.node = Path(node).resolve()
    for name in ("entry", "reference_entry", "gateway", "reference_gateway"):
        path = getattr(args, name)
        if path is None:
            continue
        path = path.resolve()
        if not path.is_file():
            parser.error(f"{name.replace('_', '-')} file not found: {path}")
        setattr(args, name, path)
    bundles = {"baseline": args.reference_gateway, "gateway": args.gateway}
    reference_args = argparse.Namespace(**{**vars(args), "entry": args.reference_entry or args.entry})
    run_order = list(reversed(bundles) if args.reverse else bundles)
    report = {"settings": vars(args), "run_order": run_order, "variants": {}, "variant_errors": {}}
    try:
        version = subprocess.check_output([str(args.node), "--version"], text=True, timeout=5).strip()
        resend.check(version.startswith("v24."), f"expected Node.js 24, got {version}")
        report["node_version"] = version
        sizes = [(0.25, 320), (0.375, 384), (0.25, 320)] if args.size_mini else [(16, 10500), (25, 12700), (16, 10500)]
        namespace = "zcode-session-pool-v1"
        fixtures = [resend.Fixture(i, mib, count, args.context_window, namespace)
                    for i, (mib, count) in enumerate(sizes)]
        short_sids = tuple(resend.conversation_id(namespace, key) for key in ("persisted-short", "persisted-short-2"))
        report["fixtures"] = [{"session_id": f.sid, "mib": f.target_mib, "history_items": f.count} for f in fixtures]
        report["short_session_id"] = short_sids[0]
        report["short_session_ids"] = short_sids
        captures = {}
        with resend.upstream(args) as (upstream_port, queue), TemporaryDirectory(prefix="bili-session-pool-seed-") as seed_root:
            common_seed = Path(seed_root).resolve() / "seed"
            print("Seeding both variants from one SQLite database", file=sys.stderr, flush=True)
            report["common_seed"] = seed(reference_args, "seed", common_seed, fixtures, short_sids, upstream_port, queue, captures)
            for name in run_order:
                print(f"Replaying {name}", file=sys.stderr, flush=True)
                run_args = reference_args if name == "baseline" else args
                try:
                    with TemporaryDirectory(prefix=f"bili-session-pool-{name}-") as temporary:
                        report["variants"][name] = run_variant(run_args, name, bundles[name], Path(temporary).resolve(),
                                                               fixtures, short_sids, upstream_port, queue, captures, common_seed)
                except (*PROBE_ERRORS, sqlite3.Error) as error:
                    report["variant_errors"][name] = str(error)
        variants = report["variants"]
        ordered = {name: variants[name] for name in bundles if name in variants}
        report["upstream_comparison"] = resend.compare(ordered) if ordered else {}
        report["ok"] = (len(variants) == 2 and variants["gateway"]["gate_pass"]
                        and variants["gateway"]["sentinel"]["metrics"]["failed_budget"] == 0
                        and all(within(sample, args.timeout) for variant in variants.values()
                                for row in variant["rounds"] for sample in row["long"])
                        and all("error" not in sample for variant in variants.values()
                                for row in variant["rounds"] for kind in ("short", "health") for sample in row[kind])
                        and all(not value["different"] and not value["missing_or_invalid"]
                                for value in report["upstream_comparison"].values()))
    except (*PROBE_ERRORS, subprocess.SubprocessError) as error:
        report.update(error=str(error), ok=False)
    print(json.dumps(report, default=str, indent=2))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
