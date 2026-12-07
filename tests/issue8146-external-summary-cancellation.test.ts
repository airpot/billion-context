// #8146 — [OpenCode host] repeated external-summary cancellations and tool
// timeouts leave outgoing requests above the advertised budget.
//
// Synthetic, small-budget reproduction of the reported shape:
//   - a same-session history that crosses a small advertised window;
//   - a DELAYED local summary provider (it never answers);
//   - a compress tool call the caller gives up on (the host-tool-timeout
//     analogue), followed by a same-session continuation.
//
// Nothing here touches a real provider, a real session or a production port.

import { strict as assert } from "node:assert";
import test, { afterEach, beforeEach } from "node:test";
import http from "node:http";
import { once } from "node:events";
import type { AddressInfo } from "node:net";

import { startServer, type ProxyOptions } from "../src/server.ts";
import { createCore, defaultConfig, type Config, type CoreMessage } from "acp-kernel";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { applyConfiguredCompression } from "../src/external-summary-compress.ts";
import { createSummaryHttpCandidate } from "../src/external-summary-http.ts";
import { _executorForTest } from "../src/external-summary-runtime.ts";
import { createSession, markDirty } from "../src/session.ts";
import type { RewriteCtx } from "../src/stream.ts";

/** Main upstream: records request bodies, answers SSE ok. */
function startMainUpstream(): Promise<{ server: http.Server; url: string; bodies: unknown[] }> {
    return new Promise((resolve) => {
        const bodies: unknown[] = [];
        const server = http.createServer((req, res) => {
            const chunks: Buffer[] = [];
            req.on("data", (c) => chunks.push(c));
            req.on("end", () => {
                try { bodies.push(JSON.parse(Buffer.concat(chunks).toString("utf8"))); } catch { /* ignore */ }
                res.writeHead(200, { "content-type": "text/event-stream" });
                res.write(`event: message_start\ndata: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":1000}}}\n\n`);
                res.write(`event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}\n\n`);
                res.write(`event: message_stop\ndata: {"type":"message_stop"}\n\n`);
                res.end();
            });
        });
        server.listen(0, "127.0.0.1", () => resolve({ server, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, bodies }));
    });
}

/** The DELAYED local summary provider: it accepts the call and never
 * answers — the controlled stand-in for a summary service that is too slow
 * for the host's own tool budget. `closed` counts the calls the proxy gave
 * up on (the request was torn down instead of hanging forever). */
function startHangingSummaryUpstream(): Promise<{ server: http.Server; url: string; calls: () => number; closed: () => number; open: () => number; succeed: () => void }> {
    return new Promise((resolve) => {
        let calls = 0;
        let closed = 0;
        let successful = false;
        const open = new Set<http.ServerResponse>();
        const server = http.createServer((req, res) => {
            calls++;
            req.on("data", () => { /* drain */ });
            req.on("end", () => {
                open.add(res);
                res.on("close", () => {
                    open.delete(res);
                    closed++;
                });
                if (successful) res.end(JSON.stringify({ choices: [{ message: { role: "assistant", content: SUMMARY }, finish_reason: "stop" }] }));
            });
        });
        server.listen(0, "127.0.0.1", () => resolve({ server, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, calls: () => calls, closed: () => closed, open: () => open.size, succeed: () => { successful = true; } }));
    });
}

function conversation(pairs = 14): unknown[] {
    const filler = "0123456789abcdef".repeat(280);
    const messages: unknown[] = [];
    for (let i = 0; i < pairs; i++) {
        messages.push({ role: "user", content: [{ type: "text", text: `chunk ${i}: ${filler}` }] });
        messages.push({ role: "assistant", content: [{ type: "text", text: `ack ${i}` }] });
    }
    messages.push({ role: "user", content: [{ type: "text", text: "final question" }] });
    return messages;
}

async function postTurn(port: number, upstreamUrl: string, session: string, pairs = 14): Promise<number> {
    const res = await fetch(`http://127.0.0.1:${port}/bili/${upstreamUrl}/v1/messages`, {
        method: "POST",
        headers: {
            "content-type": "application/json",
            "x-api-key": "k",
            "anthropic-version": "2023-06-01",
            "x-acp-session": session,
        },
        body: JSON.stringify({ model: "test-model", max_tokens: 1024, stream: true, messages: conversation(pairs) }),
    });
    await res.text();
    return res.status;
}

/** A compress tool call the caller gives up on (the host-tool-timeout
 * analogue): the request is aborted while the external summary is still in
 * flight, so the caller never sees a receipt. */
async function waitFor(predicate: () => boolean): Promise<void> {
    const deadline = Date.now() + 5000;
    while (!predicate()) {
        if (Date.now() >= deadline) throw new Error("timed out waiting for test condition");
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
}

async function compressCallAndGiveUp(port: number, conversationId: string, dispatched: () => boolean): Promise<void> {
    const controller = new AbortController();
    const request = fetch(`http://127.0.0.1:${port}/__bili/plugin/tool`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            signal: controller.signal,
            body: JSON.stringify({
                conversationId,
                tool: "compress",
                args: { content: [{ startId: "m00001", endId: "m00010", topic: "synthetic-head", summary: "synthetic hint for the first ten messages of the synthetic history" }] },
            }),
        });
    await waitFor(dispatched);
    controller.abort();
    controller.abort();
    await assert.rejects(request, { name: "AbortError" });
}

async function compressCall(port: number, conversationId: string): Promise<{ status: number; text: string }> {
    const res = await fetch(`http://127.0.0.1:${port}/__bili/plugin/tool`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
            conversationId,
            tool: "compress",
            args: { content: [{ startId: "m00001", endId: "m00010", topic: "synthetic-head", summary: "synthetic hint for the first ten messages of the synthetic history" }] },
        }),
    });
    const text = await res.text();
    return { status: res.status, text };
}

const servers: { close: () => Promise<void> }[] = [];
function trackClose(server: http.Server): void {
    servers.push({ close: () => new Promise<void>((resolve) => server.close(() => resolve(undefined))) });
}

beforeEach(() => {
    _setStoreForTest(new SessionStore({ enabled: false }));
    setRegistryForTest({});
});
afterEach(async () => {
    for (const s of servers.splice(0)) await s.close();
});

test("#8146: a caller that gives up stops the summary work and counts as a compress failure", async () => {
    const main = await startMainUpstream(); trackClose(main.server);
    const sum = await startHangingSummaryUpstream(); trackClose(sum.server);
    const server = await startServer({
        port: 0,
        host: "127.0.0.1",
        upstream: main.url,
        routes: { [main.url]: { models: { "test-model": { context: 50_000 } } } },
        modelContextLimit: 50_000,
        kernelConfig: defaultConfig(50_000, { preserveRecentMessages: 0, preserveRecentTokens: 0, compress: { minCompressRange: 100, maxSummaryLength: 20000, minSummaryLength: 50 } }),
        compress: {
            injectTool: true,
            injectNudge: true,
            externalSummary: { enabled: true, targets: ["sum/sm"] },
        },
        namedProviders: { sum: { baseUrl: sum.url, api: "openai", apiKeyEnv: "E2E_SUM_KEY", models: { sm: {} } } },
        promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session",
        log: false,
        debug: false,
        passthrough: false,
        passthroughSource: null,
        autoUpdate: false,
        autoRestartOnUpdate: false,
        updateTag: "latest",
        advisoryCheck: false,
        releaseNotesCheck: false,
        compat: { roles: {} },
        streamErrorShape: "protocol",
        mitm: { enabled: false, domains: [] },
    } as ProxyOptions);
    trackClose(server);
    let writesAfterClose = 0;
    const responses: http.ServerResponse[] = [];
    const originalListeners = new WeakMap<http.ServerResponse, Set<Function>>();
    const routeListeners = new WeakMap<http.ServerResponse, Function>();
    server.prependListener("request", (req, res) => {
        if (req.url === "/__bili/plugin/tool") originalListeners.set(res, new Set(res.listeners("close")));
    });
    server.on("request", (req, res) => {
        if (req.url !== "/__bili/plugin/tool") return;
        responses.push(res);
        const added = res.listeners("close").filter((listener) => listener.name === "onClose" && !originalListeners.get(res)?.has(listener));
        assert.equal(added.length, 1, "route installs one close listener");
        routeListeners.set(res, added[0]);
        const writeHead = res.writeHead;
        res.writeHead = function (...args: Parameters<typeof res.writeHead>) {
            if (res.destroyed) writesAfterClose++;
            return Reflect.apply(writeHead, res, args);
        } as typeof res.writeHead;
    });
    await once(server, "listening");
    const port = (server.address() as AddressInfo).port;
    process.env.E2E_SUM_KEY = "k";

    const session = "issue8146-1";
    assert.equal(await postTurn(port, main.url, session), 200, "the first turn lands");

    // The caller gives up on three compress calls while the delayed summary
    // provider is still working (the host-tool-timeout shape). Each give-up
    // must TEAR DOWN the summary request it left in flight — the caller is
    // gone, so the proxy must not keep summarizing for it.
    for (let i = 0; i < 3; i++) {
        await compressCallAndGiveUp(port, session, () => sum.calls() === i + 1);
        await waitFor(() => sum.closed() === i + 1);
    }
    assert.equal(sum.calls(), 3, "each give-up dispatched exactly one summary request");
    assert.equal(sum.closed(), 3, "the proxy tore down every summary request the caller abandoned");
    assert.equal(sum.open(), 0, "no summary request is left running after the callers gave up");

    // The next same-session compress call: it must stop with a bounded,
    // actionable refusal instead of dispatching a FOURTH summary request.
    const after = await compressCall(port, session);
    assert.equal(after.status, 200, "the refused compress call still answers the caller");
    assert.match(after.text, /COMPRESS CIRCUIT BREAKER/i, `expected the bounded stop, got:\n${after.text}`);
    assert.match(after.text, /Nothing compressed/i, "the refusal says nothing was compressed");
    assert.equal(sum.calls(), 3, "the bounded stop refuses BEFORE another dispatch");
    assert.equal(writesAfterClose, 0, "closed responses receive no late headers");
    for (const res of responses) assert.ok(!res.listeners("close").includes(routeListeners.get(res)!), "tool route removes its close listener");

    // Nothing was folded: the raw history is retained and the session is
    // unchanged (a cancelled summary is never applied).
    const status = await fetch(`http://127.0.0.1:${port}/__bili/plugin/status?conversationId=${session}`);
    const payload = (await status.json()) as { blocks?: unknown[]; contextTokens?: number | null; contextLimit?: number | null };
    assert.deepEqual(payload.blocks, [], "no fold landed — the cancelled summary was not applied");
    const forwarded = main.bodies.at(-1) as { messages?: unknown[] } | undefined;
    assert.equal(forwarded?.messages?.length, 29, "the raw history is retained end to end");

    // A normal completed response must not be mistaken for a cancellation.
    sum.succeed();
    const normalSession = "issue8146-success";
    assert.equal(await postTurn(port, main.url, normalSession), 200);
    const normal = await compressCall(port, normalSession);
    assert.equal(normal.status, 200);
    assert.equal((JSON.parse(normal.text) as { outcome: string }).outcome, "applied", normal.text);
    assert.equal(sum.calls(), 4);
    assert.ok(!responses[4].listeners("close").includes(routeListeners.get(responses[4])!));

    // Destroy after the summary succeeds but before close notification runs.
    const racingSession = "issue8146-close-race";
    assert.equal(await postTurn(port, main.url, racingSession), 200);
    const original = _executorForTest.executeBatch;
    _executorForTest.executeBatch = async (...args) => {
        const result = await original.apply(_executorForTest, args);
        assert.equal(result.results[0]?.status, "success");
        responses[5].destroy();
        return result;
    };
    try {
        await assert.rejects(compressCall(port, racingSession));
        await waitFor(() => !responses[5].listeners("close").includes(routeListeners.get(responses[5])!));
    } finally {
        _executorForTest.executeBatch = original;
    }
    const raceStatus = await fetch(`http://127.0.0.1:${port}/__bili/plugin/status?conversationId=${racingSession}`);
    assert.deepEqual(((await raceStatus.json()) as { blocks: unknown[] }).blocks, []);
    assert.equal(sum.calls(), 5);

    // Disconnect during body upload, before tool execution starts.
    const partial = http.request({ host: "127.0.0.1", port, path: "/__bili/plugin/tool", method: "POST", headers: { "content-length": "100" } });
    partial.on("error", () => {});
    partial.write("{");
    await waitFor(() => responses.length === 7);
    partial.destroy();
    await waitFor(() => responses[6].destroyed && !responses[6].listeners("close").includes(routeListeners.get(responses[6])!));
    assert.equal(writesAfterClose, 0);
    assert.equal(sum.calls(), 5);
});

const SUMMARY = "Historical build completed. Preserve src/example.ts:27, E_TEST, the constraint not to deploy, and the unfinished task of adding tests.";

function context(url: string, timeout = 5000): RewriteCtx {
    const core = createCore();
    const config = defaultConfig(400_000) as Config & { externalSummary?: unknown };
    config.externalSummary = { enabled: true, targets: [{ name: "test", protocol: "responses", url, model: "test", apiKey: "test" }], budget: { totalTimeoutMs: Math.max(1000, timeout), targetTimeoutMs: timeout } };
    config.preserveRecentMessages = 0;
    config.preserveRecentTokens = 0;
    config.compress.minCompressRange = 100;
    const session = createSession(`issue8146-${Math.random()}`);
    const messages: CoreMessage[] = [
        { id: "history", role: "assistant", contentType: "text", text: "Historical source src/example.ts:27 E_TEST; do not deploy; still add tests. ".repeat(90) },
        { id: "current", role: "user", contentType: "text", text: "Finish tests." },
    ];
    session.state = core.processTurn({ messages, state: session.state, config, tokenCount: 10000, renderTags: "text-only" }).state;
    return { core, config, session, messages, log: () => {} };
}

function input(ctx: RewriteCtx): unknown {
    return { content: [{ startId: ctx.session.state.messageRefs.byRaw.history, endId: ctx.session.state.messageRefs.byRaw.history }] };
}

async function summaryServer(handler: (res: http.ServerResponse) => void): Promise<string> {
    const server = http.createServer((req, res) => {
        req.resume();
        req.on("end", () => handler(res));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    servers.push({ close: () => new Promise<void>((resolve) => { server.closeAllConnections(); server.close(() => resolve()); }) });
    return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

function sendSummary(res: http.ServerResponse): void {
    res.end(JSON.stringify({ status: "completed", output_text: SUMMARY }));
}

test("pre-abort and queued abort do not count; a released permit permits a normal fold", async () => {
    let calls = 0;
    const url = await summaryServer((res) => { calls++; sendSummary(res); });
    const ctx = context(url);
    const before = JSON.stringify(ctx.session.state);
    const pre = new AbortController(); pre.abort();
    assert.equal((await applyConfiguredCompression(input(ctx), ctx, undefined, pre.signal)).outcome, "refused");
    let release!: () => void;
    const held = new Promise<string>((resolve) => { release = () => resolve("held"); });
    let entered = 0;
    const holders = Array.from({ length: 4 }, () => _executorForTest.executeBatch(
        [{ content: "hold", instructions: "hold" }],
        [{ summarize: () => { entered++; return held; } }],
        { totalTimeoutMs: 10000, targetTimeoutMs: 10000, maxSummaryBytes: 65536 }));
    try {
        await waitFor(() => entered === 4);
        for (let index = 0; index < 3; index++) {
            const controller = new AbortController();
            const pending = applyConfiguredCompression(input(ctx), ctx, undefined, controller.signal);
            await new Promise((resolve) => setImmediate(resolve));
            controller.abort(); controller.abort();
            assert.equal((await pending).outcome, "refused");
        }
        assert.equal(calls, 0);
        assert.equal(ctx.session.metadata.compressFailStreak, undefined);
        assert.equal(JSON.stringify(ctx.session.state), before);
    } finally {
        release();
        await Promise.all(holders);
    }
    const normal = new AbortController();
    const result = await applyConfiguredCompression(input(ctx), ctx, undefined, normal.signal);
    assert.equal(result.outcome, "applied", result.text);
    normal.abort(); normal.abort();
    assert.equal(ctx.session.state.blocks[0].summary, SUMMARY);
    assert.equal(calls, 1);
});

test("dispatch observation does not replace the candidate method", async () => {
    const url = await summaryServer(sendSummary);
    const expected = createSummaryHttpCandidate({ protocol: "responses", url, model: "test", headers: {} }, 65536);
    const ctx = context(url);
    const original = _executorForTest.executeBatch;
    let inspected = false;
    _executorForTest.executeBatch = async (...args) => {
        inspected = true;
        assert.equal(args[1][0].summarize.toString(), expected.summarize.toString(), "candidate method must remain the factory implementation");
        return original.apply(_executorForTest, args);
    };
    try {
        const result = await applyConfiguredCompression(input(ctx), ctx);
        assert.equal(result.outcome, "applied", result.text);
        assert.equal(inspected, true);
    } finally {
        _executorForTest.executeBatch = original;
    }
});

test("a plan result that bypasses dispatch observation is refused without a fold", async () => {
    let calls = 0;
    const url = await summaryServer((res) => { calls++; sendSummary(res); });
    const ctx = context(url);
    const original = _executorForTest.executeBatch;
    _executorForTest.executeBatch = async () => ({ status: "finished", results: [{ status: "success", summary: SUMMARY, targetIndex: 0, attempts: [{ targetIndex: 0, outcome: "success" }] }] });
    try {
        const result = await applyConfiguredCompression(input(ctx), ctx);
        assert.equal(result.outcome, "refused", result.text);
        assert.match(result.text, /observation/i);
        assert.equal(ctx.session.state.blocks.length, 0);
        assert.equal(ctx.session.metadata.compressFailStreak, undefined);
        assert.equal(calls, 0);
    } finally {
        _executorForTest.executeBatch = original;
    }
});

test("a success without an observed candidate start is refused even if the batch attached", async () => {
    const url = await summaryServer(sendSummary);
    const ctx = context(url);
    const original = _executorForTest.executeBatch;
    _executorForTest.executeBatch = async (...args) => {
        const empty = await original.call(_executorForTest, args[0], [], args[2], args[3], args[4]);
        assert.equal(empty.status, "failed");
        return { status: "finished", results: [{ status: "success", summary: SUMMARY, targetIndex: 0, attempts: [{ targetIndex: 0, outcome: "success" }] }] };
    };
    try {
        const result = await applyConfiguredCompression(input(ctx), ctx);
        assert.equal(result.outcome, "refused", result.text);
        assert.match(result.text, /observation/i);
        assert.equal(ctx.session.state.blocks.length, 0);
    } finally {
        _executorForTest.executeBatch = original;
    }
});

test("concurrent queued cancellation does not inherit another call's dispatch", async () => {
    let calls = 0;
    const url = await summaryServer(() => { calls++; });
    let release!: () => void;
    const held = new Promise<string>((resolve) => { release = () => resolve("held"); });
    let entered = 0;
    const holders = Array.from({ length: 3 }, () => _executorForTest.executeBatch(
        [{ content: "hold", instructions: "hold" }],
        [{ summarize: () => { entered++; return held; } }],
        { totalTimeoutMs: 10000, targetTimeoutMs: 10000, maxSummaryBytes: 65536 }));
    const active = context(url);
    const queued = context(url);
    const activeAbort = new AbortController();
    const queuedAbort = new AbortController();
    try {
        await waitFor(() => entered === 3);
        const running = applyConfiguredCompression(input(active), active, undefined, activeAbort.signal);
        await waitFor(() => calls === 1);
        const waiting = applyConfiguredCompression(input(queued), queued, undefined, queuedAbort.signal);
        await new Promise((resolve) => setImmediate(resolve));
        queuedAbort.abort();
        assert.equal((await waiting).outcome, "refused");
        assert.equal(queued.session.metadata.compressFailStreak, undefined);
        activeAbort.abort();
        assert.match((await running).text, /caller cancelled/);
        assert.equal((active.session.metadata.compressFailStreak as { n: number }).n, 1);
        assert.equal(active.session.state.blocks.length, 0);
        assert.equal(queued.session.state.blocks.length, 0);
        assert.equal(calls, 1);
    } finally {
        activeAbort.abort(); queuedAbort.abort();
        release();
        await Promise.all(holders);
    }
});

test("candidate input rejection counts as a started candidate even before HTTP dispatch", async () => {
    let calls = 0;
    const url = await summaryServer((res) => { calls++; sendSummary(res); });
    const ctx = context(url);
    (ctx.config as Config & { externalSummary: unknown }).externalSummary = {
        enabled: true,
        targets: [{ name: "test", protocol: "responses", url, model: "test", apiKey: "test", contextWindow: 2048, outputTokens: 1900 }],
    };
    for (let index = 0; index < 3; index++) {
        const result = await applyConfiguredCompression(input(ctx), ctx);
        assert.equal(result.outcome, "refused");
        assert.match(result.text, /input exceeds the target context budget/);
        assert.equal((ctx.session.metadata.compressFailStreak as { n: number }).n, index + 1);
        assert.equal(ctx.session.state.blocks.length, 0);
    }
    assert.match((await applyConfiguredCompression(input(ctx), ctx)).text, /CIRCUIT BREAKER/);
    assert.equal(calls, 0, "input validation rejected before any HTTP request");
});

test("a recorded attempt cancelled before candidate dispatch does not count", async () => {
    let calls = 0;
    const url = await summaryServer((res) => { calls++; sendSummary(res); });
    const ctx = context(url);
    const original = _executorForTest.executeBatch;
    let recorded = 0;
    _executorForTest.executeBatch = async (...args) => {
        const result = await original.apply(_executorForTest, args);
        recorded += result.results.reduce((sum, item) => sum + item.attempts.length, 0);
        return result;
    };
    try {
        for (let index = 0; index < 3; index++) {
            const controller = new AbortController();
            // The acquire continuation schedules the candidate between these
            // microtasks; abort wins before the scheduled candidate executes.
            queueMicrotask(() => queueMicrotask(() => controller.abort()));
            const result = await applyConfiguredCompression(input(ctx), ctx, undefined, controller.signal);
            assert.equal(result.outcome, "refused");
            assert.match(result.text, /cancelled or session changed/);
            assert.equal(ctx.session.metadata.compressFailStreak, undefined);
            assert.equal(ctx.session.state.blocks.length, 0);
        }
    } finally {
        _executorForTest.executeBatch = original;
    }
    assert.equal(recorded, 3, "each pre-dispatch cancellation still recorded an attempt");
    assert.equal(calls, 0);
    assert.equal((await applyConfiguredCompression(input(ctx), ctx)).outcome, "applied");
    assert.equal(calls, 1);
});

test("a successful summary cancelled before commit is discarded and counted once", async () => {
    let calls = 0;
    const url = await summaryServer((res) => { calls++; sendSummary(res); });
    const ctx = context(url);
    const controller = new AbortController();
    const original = _executorForTest.executeBatch;
    _executorForTest.executeBatch = async (...args) => {
        const result = await original.apply(_executorForTest, args);
        assert.equal(result.status, "finished");
        assert.equal(result.results[0]?.status, "success");
        controller.abort(); controller.abort();
        return result;
    };
    try {
        const result = await applyConfiguredCompression(input(ctx), ctx, undefined, controller.signal);
        assert.equal(result.outcome, "refused");
        assert.match(result.text, /caller cancelled/);
        assert.equal(ctx.session.state.blocks.length, 0);
        assert.equal((ctx.session.metadata.compressFailStreak as { n: number }).n, 1);
        assert.equal(calls, 1);
    } finally {
        _executorForTest.executeBatch = original;
    }
});

test("state or revision changes take precedence over cancellation after dispatch", async () => {
    let action: () => void = () => {};
    let calls = 0;
    const url = await summaryServer((res) => { calls++; action(); sendSummary(res); });
    for (const change of ["state", "revision"] as const) {
        const ctx = context(url);
        for (let index = 0; index < 3; index++) {
            const controller = new AbortController();
            action = () => {
                if (change === "state") ctx.session.state = { ...ctx.session.state };
                else markDirty(ctx.session);
                controller.abort(); controller.abort();
            };
            const result = await applyConfiguredCompression(input(ctx), ctx, undefined, controller.signal);
            assert.equal(result.outcome, "refused");
            assert.match(result.text, /session changed/);
            assert.equal(ctx.session.state.blocks.length, 0);
            assert.equal(ctx.session.metadata.compressFailStreak, undefined);
        }
    }
    assert.equal(calls, 6);
});

test("downstream target timeout counts once per dispatch and opens the breaker", async () => {
    let calls = 0;
    const url = await summaryServer(() => { calls++; });
    const ctx = context(url, 150);
    for (let index = 0; index < 3; index++) {
        const controller = new AbortController();
        const result = await applyConfiguredCompression(input(ctx), ctx, undefined, controller.signal);
        assert.equal(result.outcome, "refused");
        assert.match(result.text, /target-timeout/i);
        controller.abort(); controller.abort();
        assert.equal((ctx.session.metadata.compressFailStreak as { n: number }).n, index + 1);
        assert.equal(ctx.session.state.blocks.length, 0);
    }
    const blocked = await applyConfiguredCompression(input(ctx), ctx);
    assert.match(blocked.text, /CIRCUIT BREAKER/);
    assert.equal(calls, 3);
});
