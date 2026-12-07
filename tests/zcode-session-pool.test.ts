import assert from "node:assert/strict";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { Agent, createServer, request, type ClientRequest, type IncomingHttpHeaders, type IncomingMessage, type RequestOptions, type Server, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { text } from "node:stream/consumers";
import { test, type TestContext } from "node:test";
import { setImmediate } from "node:timers/promises";

const loopback = "127.0.0.1";
const requestIdHeader = "x-fixture-request";
const ownerHeader = "x-bili-pool-owner";
const localTimingHeader = "x-bili-pool-local-ms";
const smallBody = '{"input":"small"}';
const largeBody = JSON.stringify({ input: "x".repeat(128) });
const timeout = 12_000;

interface PoolStatus {
    queued: number;
    queuedBytes: number;
    waitedHeavy: number;
    admittedHeavy: number;
    rejected: number;
    shards: Array<{ ready: boolean; preparingLight: number; preparingHeavy: boolean }>;
}

function portOf(server: Server): number {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    assert.equal(address.address, loopback);
    return address.port;
}

async function startPool(t: TestContext, ids: string[], maxQueuedBytes = 1024) {
    const directory = await mkdtemp(join(tmpdir(), "zcode-session-pool-"));
    const arrivals = new Map(ids.map((id) => [id, Promise.withResolvers<{ body: string; headers: IncomingHttpHeaders; reply: ServerResponse }>()]));
    const backend = createServer((req, reply) => {
        if (req.url === "/__bili/health") {
            reply.end('{"ok":true}');
            return;
        }
        const arrival = arrivals.get(String(req.headers[requestIdHeader]));
        if (req.url !== "/v1/responses" || !arrival) {
            reply.writeHead(404).end();
            return;
        }
        let body = "";
        req.setEncoding("utf8");
        req.on("data", (part: string) => { body += part; });
        req.on("error", () => {});
        req.on("end", () => arrival.resolve({ body, headers: req.headers, reply }));
    });
    const servers = [backend];
    t.after(async () => {
        await Promise.all(servers.map((server) => new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
        })));
        await rm(directory, { recursive: true, force: true });
    });
    await once(backend.listen(0, loopback), "listening", { signal: t.signal });

    const routesFile = join(directory, "routes.json");
    const configFile = join(directory, "config.json");
    await writeFile(routesFile, JSON.stringify(Object.fromEntries(ids.map((id) => [id, "fixture"]))));
    await writeFile(configFile, JSON.stringify({
        port: 0, shards: [{ id: "fixture", port: portOf(backend) }], routesFile,
        heavyBytes: 64, maxQueued: 4, maxQueuedBytes,
    }));

    const originalArgv = process.argv;
    const signals = ["SIGINT", "SIGTERM"] as const;
    const originalListeners = new Map(signals.map((signal) => [signal, process.listeners(signal)]));
    const listen = channel("tracing:net.server.listen:asyncStart");
    const capture = (message: unknown) => {
        const { server } = message as { server: Server };
        servers.push(server);
    };
    const entry = new URL("../scripts/zcode-session-pool.ts", import.meta.url);
    entry.searchParams.set("fixture", directory);
    listen.subscribe(capture);
    try {
        process.argv = [process.execPath, entry.pathname, configFile];
        await import(entry.href);
    } finally {
        process.argv = originalArgv;
        listen.unsubscribe(capture);
        for (const signal of signals) {
            for (const listener of process.listeners(signal)) {
                if (!originalListeners.get(signal)!.includes(listener)) process.off(signal, listener);
            }
        }
    }
    const [, gateway] = servers;
    assert.equal(servers.length, 2);
    if (!gateway.listening) await once(gateway, "listening", { signal: t.signal });
    const port = portOf(gateway);

    // Observe dispatch before sockets race to reach the fake shard.
    const dispatches: string[] = [];
    const callerAgent = new Agent();
    const outgoing = channel("http.client.request.created");
    const recordDispatch = (message: unknown) => {
        const { request } = message as { request: ClientRequest };
        if ("agent" in request && request.agent === callerAgent) return;
        const id = request.getHeader(requestIdHeader);
        if (typeof id === "string" && arrivals.has(id)) dispatches.push(id);
    };
    outgoing.subscribe(recordDispatch);
    t.after(() => {
        outgoing.unsubscribe(recordDispatch);
        callerAgent.destroy();
    });

    function send(path: string, options?: RequestOptions, body?: string): Promise<IncomingMessage> {
        const pending = new Promise<IncomingMessage>((resolve, reject) => {
            const client = request({ hostname: loopback, port, path, agent: callerAgent, signal: t.signal, ...options }, (response) => {
                response.on("error", () => {});
                resolve(response);
            });
            client.on("error", reject);
            client.end(body);
        });
        void pending.catch(() => {});
        return pending;
    }
    async function status(): Promise<PoolStatus> {
        const response = await send("/__bili/pool/status");
        assert.equal(response.statusCode, 200);
        return JSON.parse(await text(response)) as PoolStatus;
    }
    async function waitForQueue(id: string, count: number, bytes: number): Promise<PoolStatus> {
        for (;;) {
            const state = await status();
            assert.ok(!dispatches.includes(id), `${id} dispatched while it should be waiting`);
            assert.equal(state.rejected, 0);
            if (state.queued < count) continue;
            assert.equal(state.queued, count);
            assert.equal(state.queuedBytes, bytes);
            return state;
        }
    }
    function post(id: string, body = smallBody, session = id): Promise<IncomingMessage> {
        return send("/v1/responses", {
            method: "POST",
            headers: {
                "content-type": "application/json", "content-length": Buffer.byteLength(body), "x-bili-plugin": "zcode",
                "x-bili-plugin-conversation": session, [requestIdHeader]: id,
                [ownerHeader]: "fixture-only", [localTimingHeader]: "1",
            },
        }, body);
    }
    assert.equal((await status()).shards[0].ready, true);
    return { post, status, waitForQueue, dispatches, arrived: (id: string) => arrivals.get(id)!.promise };
}

async function expectReply(pending: Promise<IncomingMessage>, reason: "small-body" | "large-body"): Promise<IncomingMessage> {
    const response = await pending;
    assert.equal(response.statusCode, 200);
    assert.equal(response.headers["x-bili-pool-shard"], "fixture");
    assert.match(String(response.headers["server-timing"]), new RegExp(`bili-pool-queue;dur=\\d+\\.\\d{2};desc="${reason}"`));
    return response;
}

for (const trigger of ["first text delta", "one-second grace"] as const) {
    test(`a light SSE releases a waiting heavy at its ${trigger}`, { timeout }, async (t) => {
        const pool = await startPool(t, ["stream", "heavy"]);
        t.mock.timers.enable({ apis: ["setTimeout"] });
        const streaming = pool.post("stream");
        const { reply } = await pool.arrived("stream");
        const heavy = pool.post("heavy", largeBody);
        await pool.waitForQueue("heavy", 1, largeBody.length);

        async function expectWaiting() {
            const state = await pool.status();
            assert.equal(state.queued, 1);
            assert.equal(state.queuedBytes, largeBody.length);
            assert.equal(state.shards[0].preparingLight, 1);
            assert.deepEqual(pool.dispatches, ["stream"]);
        }
        reply.writeHead(200, { "content-type": "text/event-stream" });
        reply.flushHeaders();
        const reader = (await expectReply(streaming, "small-body"))[Symbol.asyncIterator]();
        await expectWaiting();

        async function expectBytes(expected: Buffer) {
            const chunks: Buffer[] = [];
            let received = 0;
            while (received < expected.length) {
                const { done, value } = await reader.next();
                assert.equal(done, false);
                assert.ok(value);
                chunks.push(Buffer.from(value));
                received += value.length;
            }
            assert.deepEqual(Buffer.concat(chunks), expected);
        }
        const invalid = Buffer.from(': keepalive\r\n\r\ndata: {broken}\r\n\r\ndata: {"type":"response.output_text.delta","delta":""}\r\n\r\n');
        reply.write(invalid);
        await expectBytes(invalid);
        await expectWaiting();
        t.mock.timers.tick(999);
        await setImmediate();
        await expectWaiting();

        if (trigger === "first text delta") {
            const delta = Buffer.from('data: {"type":"response.output_text.delta","delta":"雪"}\r\n\r\n');
            const split = delta.indexOf(Buffer.from("雪")) + 1;
            reply.write(delta.subarray(0, split));
            await expectBytes(delta.subarray(0, split));
            await expectWaiting();
            reply.write(delta.subarray(split));
            await expectBytes(delta.subarray(split));
        } else {
            t.mock.timers.tick(1);
        }
        const upstream = await pool.arrived("heavy");
        assert.equal(upstream.body, largeBody);
        assert.equal(reply.writableEnded, false);
        assert.equal((await pool.status()).queuedBytes, 0);
        upstream.reply.end("heavy");
        assert.equal(await text(await expectReply(heavy, "large-body")), "heavy");
        const terminal = Buffer.from("data: [DONE]\r\n\r\n");
        reply.end(terminal);
        await expectBytes(terminal);
        assert.equal((await reader.next()).done, true);
    });
}

test("a waiting heavy lets at most four more lights start before its turn", { timeout }, async (t) => {
    const lights = Array.from({ length: 7 }, (_, i) => `light-${i}`);
    const budget = largeBody.length + 3 * smallBody.length;
    const pool = await startPool(t, [...lights, "heavy", "overflow", "repeat"], budget);
    const first = pool.post(lights[0]);
    const active = await pool.arrived(lights[0]);
    assert.equal(active.headers[ownerHeader], undefined);
    assert.equal(active.headers[localTimingHeader], undefined);
    const heavy = pool.post("heavy", largeBody);
    const waiting = await pool.waitForQueue("heavy", 1, largeBody.length);
    assert.equal(waiting.waitedHeavy, 1);
    assert.equal(waiting.shards[0].preparingLight, 1);

    const later: Promise<IncomingMessage>[] = [first];
    for (let i = 1; i < lights.length; i++) {
        later.push(pool.post(lights[i]));
        if (i <= 3) await pool.arrived(lights[i]);
        else await pool.waitForQueue(lights[i], i - 2, largeBody.length + (i - 3) * smallBody.length);
    }
    const overflow = await pool.post("overflow");
    assert.equal(overflow.statusCode, 503);
    assert.deepEqual(JSON.parse(await text(overflow)), { ok: false, error: { type: "pool_queue_budget" } });
    assert.equal((await pool.status()).queuedBytes, budget);

    active.reply.writeHead(200, { [localTimingHeader]: "2000", "server-timing": "fixture-backend;dur=3" }).end("light");
    const firstResponse = await expectReply(first, "small-body");
    assert.match(String(firstResponse.headers["server-timing"]), /^fixture-backend;dur=3, bili-pool-queue;/);
    assert.doesNotMatch(String(firstResponse.headers["server-timing"]), /bili-pool-local/);
    assert.equal(firstResponse.headers[localTimingHeader], undefined);
    assert.equal(await text(firstResponse), "light");
    await pool.arrived(lights[4]);
    assert.deepEqual(pool.dispatches, lights.slice(0, 5));

    async function finishLight(i: number) {
        const upstream = await pool.arrived(lights[i]);
        assert.equal(upstream.body, smallBody);
        upstream.reply.end("light");
        assert.equal(await text(await expectReply(later[i], "small-body")), "light");
    }
    await finishLight(1);
    await setImmediate();
    const capped = await pool.status();
    assert.equal(capped.shards[0].preparingLight, 3);
    assert.equal(capped.admittedHeavy, 0);
    assert.equal(capped.queued, 3);
    assert.equal(capped.queuedBytes, largeBody.length + 2 * smallBody.length);
    assert.deepEqual(pool.dispatches, lights.slice(0, 5));

    await Promise.all([2, 3, 4].map(finishLight));
    const upstreamHeavy = await pool.arrived("heavy");
    await Promise.all([5, 6].map((i) => pool.arrived(lights[i])));
    assert.deepEqual(pool.dispatches, [...lights.slice(0, 5), "heavy", ...lights.slice(5)]);
    const drained = await pool.status();
    assert.equal(drained.shards[0].preparingHeavy, true);
    assert.equal(drained.admittedHeavy, 1);
    assert.equal(drained.rejected, 1);
    assert.equal(drained.queued, 0);
    assert.equal(drained.queuedBytes, 0);

    const repeat = pool.post("repeat", smallBody, lights[0]);
    const repeated = await pool.arrived("repeat");
    assert.equal(repeated.body, smallBody);
    repeated.reply.end("repeat");
    assert.equal(await text(await expectReply(repeat, "small-body")), "repeat");
    upstreamHeavy.reply.end("heavy");
    assert.equal(await text(await expectReply(heavy, "large-body")), "heavy");
    await Promise.all([5, 6].map(finishLight));
});
