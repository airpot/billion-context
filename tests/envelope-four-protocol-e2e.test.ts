import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import test from "node:test";
import { defaultConfig } from "acp-kernel";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest, _resetStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { startServer } from "../src/server.ts";
import { _resetSessionsForTest, flushAllSessions } from "../src/session.ts";

const model = "gpt-test";
const listen = (server: http.Server) => server.listening ? Promise.resolve() : once(server, "listening").then(() => undefined);

test("four protocols create, append, reanchor and reject unpinned envelope requests", async () => {
    const dir = mkdtempSync(join(tmpdir(), "envelope-four-"));
    for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"]) process.env[key] = dir;
    process.env.BILI_TEST_FORCE_FULL_DDL = "1";
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    process.env.BILI_ROLLOUT_PLUGIN_ENVELOPE = "1";
    process.env.BILI_ROLLOUT_PLUGIN_LANE_SERVER_HISTORY = "1";
    const outbound: Array<{ path: string; body: Record<string, unknown>; raw: string }> = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => chunks.push(chunk));
        req.on("end", () => {
            const raw = Buffer.concat(chunks).toString("utf8");
            outbound.push({ path: req.url ?? "", body: JSON.parse(raw) as Record<string, unknown>, raw });
            res.writeHead(200, { "content-type": "application/json" });
            const response = req.url?.includes("generateContent")
                ? { candidates: [{ content: { role: "model", parts: [{ text: "ok" }] }, finishReason: "STOP" }], usageMetadata: { promptTokenCount: 10, candidatesTokenCount: 1 } }
                : req.url?.endsWith("/messages")
                    ? { id: "msg-test", type: "message", role: "assistant", model, content: [{ type: "text", text: "ok" }], stop_reason: "end_turn", usage: { input_tokens: 10, output_tokens: 1 } }
                    : req.url?.endsWith("/responses")
                        ? { id: "resp-test", object: "response", status: "completed", model, output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "ok" }] }], usage: { input_tokens: 10, output_tokens: 1 } }
                        : { id: "chat-test", object: "chat.completion", model, choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 1, total_tokens: 11 } };
            res.end(JSON.stringify(response));
        });
    });
    let server: http.Server | undefined;
    try {
        setRegistryForTest({});
        _setStoreForTest(new SessionStore({ dir: join(dir, "sessions"), enabled: true, debounceMs: 15 }));
        upstream.listen(0, "127.0.0.1");
        await listen(upstream);
        const origin = `http://127.0.0.1:${(upstream.address() as { port: number }).port}`;
        const opts: ProxyOptions = {
            port: 0, host: "127.0.0.1", upstream: origin,
            routes: { [origin]: { models: { [model]: { context: 400_000 } } } },
            modelContextLimit: 400_000, kernelConfig: defaultConfig(400_000),
            compress: { injectTool: false, injectNudge: false },
            promptCache: { routing: "auto" }, sessionHeader: "x-acp-session",
            log: true, debug: false, passthrough: false, autoUpdate: false,
            compat: { roles: {} }, streamErrorShape: "protocol", passthroughSource: null,
            autoRestartOnUpdate: false, updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false,
            mitm: { enabled: false, domains: [] },
        };
        server = await startServer(opts);
        await listen(server);
        let base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
        const cases = [
            { name: "openai", path: "/v1/chat/completions", user: { role: "user", content: [{ type: "text", text: "hello" }, { type: "image_url", image_url: { url: "data:image/png;base64,AA==" } }] }, assistant: { role: "assistant", content: "ok" } },
            { name: "anthropic", path: "/v1/messages", user: { role: "user", content: "hello" }, assistant: { role: "assistant", content: [{ type: "thinking", thinking: "thought", signature: "sig-anthropic" }, { type: "text", text: "ok" }] } },
            { name: "google", path: `/v1beta/models/${model}:generateContent`, user: { role: "user", parts: [{ text: "hello" }] }, assistant: { role: "model", parts: [{ text: "ok", thoughtSignature: "sig-google" }] } },
            { name: "responses", path: "/v1/responses", user: { role: "user", content: "hello" }, assistant: { role: "assistant", content: "ok" } },
        ];
        for (const lane of cases) {
            const sid = `env-four-${lane.name}`;
            const post = async (env: Record<string, unknown>, requestSid = sid) => {
                const response = await fetch(base + lane.path, {
                    method: "POST", headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": requestSid },
                    body: JSON.stringify({ model, stream: false, x_bili_system: "private-system", x_bili_env: env }),
                    signal: AbortSignal.timeout(30_000),
                });
                return { status: response.status, fault: response.headers.get("x-bili-env-fault"), ack: response.headers.get("x-bili-ack"), text: await response.text() };
            };
            const entry = (id: string, msg: Record<string, unknown>) => ({ id, msg });
            const create = await post({ v: 1, cmd: "create", entries: [entry("u1", lane.user), entry("a1", lane.assistant)] });
            assert.equal(create.status, 200, `${lane.name} create: ${create.text}`);
            assert.match(create.ack ?? "", /^\d+,2$/, `${lane.name} create ack`);
            const sent = outbound.at(-1)?.body;
            assert.ok(sent);
            assert.equal("x_bili_env" in sent, false);
            assert.equal("x_bili_system" in sent, false);
            if (lane.name === "openai") assert.match(JSON.stringify(sent), /data:image\/png;base64,AA==/);
            if (lane.name === "anthropic") assert.match(JSON.stringify(sent), /sig-anthropic/);
            if (lane.name === "google") assert.match(JSON.stringify(sent), /sig-google/);
            await flushAllSessions();
            await new Promise<void>((resolve) => server!.close(() => resolve()));
            _resetSessionsForTest();
            _resetStoreForTest();
            _setStoreForTest(new SessionStore({ dir: join(dir, "sessions"), enabled: true, debounceMs: 15 }));
            server = await startServer(opts);
            await listen(server);
            base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
            const append = await post({ v: 1, cmd: "append", anchorId: "a1", entries: [entry("u2", lane.user)] });
            assert.equal(append.status, 200, `${lane.name} append: ${append.text}`);
            assert.match(append.ack ?? "", /^\d+,3$/, `${lane.name} append ack`);
            const beforeBad = outbound.length;
            const stale = await post({ v: 1, cmd: "append", anchorId: "missing", entries: [entry("u3", lane.user)] });
            assert.equal(stale.status, 400, `${lane.name} stale anchor`);
            assert.equal(stale.fault, "envelope_reanchor");
            assert.equal(outbound.length, beforeBad, `${lane.name} rejected request never reaches upstream`);
            const recovery = await post({ v: 1, cmd: "create", entries: [entry("u1", lane.user), entry("u2", lane.user)] });
            assert.equal(recovery.status, 200, `${lane.name} structural reanchor create: ${recovery.text}`);
            assert.match(recovery.ack ?? "", /^\d+,2$/, `${lane.name} structural reanchor ack confirms the dropped id is no longer live`);
            const duplicateIds = await post({ v: 1, cmd: "create", entries: [entry("u1", lane.user), entry("u1", lane.assistant)] });
            assert.equal(duplicateIds.status, 400, `${lane.name} duplicate ids are rejected: ${duplicateIds.text}`);
            assert.equal(duplicateIds.fault, "envelope_malformed");
            const afterDuplicate = await post({ v: 1, cmd: "append", anchorId: "u2", entries: [entry("u3", lane.user)] });
            assert.equal(afterDuplicate.status, 200, `${lane.name} append after rejected duplicate ids: ${afterDuplicate.text}`);
            assert.match(afterDuplicate.ack ?? "", /^\d+,3$/);

            const sample = { v: 1, cmd: "create", entries: [entry("u1", lane.user)] };
            process.env.BILI_ROLLOUT_PLUGIN_LANE_SERVER_HISTORY = "0";
            const prior = outbound.length;
            const unpinned = await post(sample, `${sid}-unpinned`);
            assert.equal(unpinned.status, 400, `${lane.name} missing pin: ${unpinned.text}`);
            assert.equal(unpinned.fault, "envelope_malformed");
            assert.equal(outbound.length, prior);
            process.env.BILI_ROLLOUT_PLUGIN_LANE_SERVER_HISTORY = "1";
            for (const gate of ["BILI_ROLLOUT_EGRESS_PLANE", "BILI_ROLLOUT_PLUGIN_ENVELOPE"]) {
                process.env[gate] = "0";
                const blocked = await post(sample, `${sid}-${gate}`);
                assert.equal(blocked.status, 400, `${lane.name} ${gate} off: ${blocked.text}`);
                assert.equal(blocked.fault, "envelope_malformed");
                assert.equal(outbound.length, prior);
                process.env[gate] = "1";
            }
        }
        for (const lane of cases) {
            const field = lane.name === "google" ? "contents" : lane.name === "responses" ? "input" : "messages";
            const body = JSON.stringify({ model, stream: false, [field]: [lane.user] });
            const sendLegacy = async () => {
                const response = await fetch(base + lane.path, {
                    method: "POST", headers: { "content-type": "application/json", "x-bili-plugin": "pi", "x-acp-session": `legacy-${lane.name}` },
                    body, signal: AbortSignal.timeout(30_000),
                });
                assert.equal(response.status, 200, `${lane.name} legacy: ${await response.text()}`);
                return outbound.at(-1)!.raw;
            };
            delete process.env.BILI_ROLLOUT_EGRESS_PLANE;
            delete process.env.BILI_ROLLOUT_PLUGIN_ENVELOPE;
            const defaults = await sendLegacy();
            process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
            process.env.BILI_ROLLOUT_PLUGIN_ENVELOPE = "0";
            const explicitOff = await sendLegacy();
            assert.equal(explicitOff, defaults, `${lane.name} default and explicit-off wire must match`);
        }
        const privateOnly = await fetch(base + "/v1/chat/completions", {
            method: "POST", headers: { "content-type": "application/json" },
            body: JSON.stringify({ model, x_bili_system: "private", action: "not-a-conversation" }),
            signal: AbortSignal.timeout(30_000),
        });
        assert.equal(privateOnly.status, 200);
        assert.equal("x_bili_system" in outbound.at(-1)!.body, false);
        const beforePrivate = outbound.length;
        const escapedEnvelope = await fetch(base + "/v1/embeddings", {
            method: "POST", headers: { "content-type": "application/json" },
            body: '{"model":"gpt-test","x_bili_\\u0065nv":{"private":"value"}}',
            signal: AbortSignal.timeout(30_000),
        });
        assert.equal(escapedEnvelope.status, 400);
        assert.equal(escapedEnvelope.headers.get("x-bili-env-fault"), "envelope_malformed");
        assert.equal(outbound.length, beforePrivate);
    } finally {
        if (server) await new Promise<void>((resolve) => server!.close(() => resolve()));
        await new Promise<void>((resolve) => upstream.close(() => resolve()));
        _resetStoreForTest();
        rmSync(dir, { recursive: true, force: true });
    }
});
