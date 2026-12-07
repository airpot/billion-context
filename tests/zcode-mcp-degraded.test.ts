// #1892: the zcode mcp-entry must never die before the MCP handshake when
// native routing has nothing to wrap (empty personal store / signing wall /
// no store). Master exited with code 0 pre-initialize — the client saw
// "Connection closed". The degraded entry stays a valid MCP server: idle
// (empty tool list, loud isError on tools/call) with no healthy proxy, and
// serves the REAL ACP tools through any live proxy it can find (cert-MITM
// boxes). Real-process e2e against the tsx source, sandboxed XDG + zcode
// data dir so the child can never touch the developer's real stores.

import test from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import http from "node:http";
import { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { rmrf } from "./tmp-rm.ts";

const ROOT = path.resolve(import.meta.dirname, "..");
const ENTRY = path.join(ROOT, "src", "zcode", "mcp-entry.ts");

interface Harness {
    child: ChildProcess;
    lines: string[];
    send(msg: unknown): void;
    exit: Promise<number | null>;
}

function sandboxEnv(sandbox: string, extra: Record<string, string> = {}): NodeJS.ProcessEnv {
    const env: NodeJS.ProcessEnv = { ...process.env };
    for (const key of [
        "BILLION_CONTEXT_PROXY",
        "BILLION_CONTEXT_ATTACH",
        "BILLION_CONTEXT_PLUGIN",
        "BILI_MCP_PROXY",
        "BILI_MCP_DEFAULT_ORIGIN",
        "BILI_PROVIDER_REWRITES",
        "BILI_MITM_HOSTS",
        "BILI_ZCODE_ROUTE",
        "BILI_NATIVE_ZCODE",
        "BILI_CONFIG_FILE",
        "ACP_PROVIDERS",
        "BILI_CONVERSATION_ID",
        "CLAUDE_CODE_SESSION_ID",
        "BILI_MCP_NO_ORPHAN_ADOPT",
        "ZCODE_PERSONAL_PROVIDER_CONFIG_FILE",
        "NODE_TEST_CONTEXT",
    ]) {
        delete env[key];
    }
    env.XDG_STATE_HOME = sandbox;
    env.XDG_CACHE_HOME = path.join(sandbox, "cache");
    env.XDG_DATA_HOME = path.join(sandbox, "data");
    env.XDG_CONFIG_HOME = path.join(sandbox, "config");
    return { ...env, ...extra };
}

function spawnEntry(env: NodeJS.ProcessEnv): Harness {
    const child = spawn(process.execPath, ["--import", "tsx", ENTRY], { env, stdio: ["pipe", "pipe", "pipe"] });
    const lines: string[] = [];
    createInterface({ input: child.stdout! }).on("line", (line) => {
        if (line.trim()) lines.push(line.trim());
    });
    child.stderr!.on("data", () => {});
    const exit = new Promise<number | null>((resolve) => child.on("exit", (code) => resolve(code)));
    return { child, lines, send: (msg) => child.stdin!.write(JSON.stringify(msg) + "\n"), exit };
}

function byId(lines: string[], n: number): Record<string, unknown> {
    return JSON.parse(lines.find((l) => (JSON.parse(l) as { id?: number }).id === n) ?? "{}");
}

async function waitFor(cond: () => boolean, what: string, ms = 15000): Promise<void> {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
        if (cond()) return;
        await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error(`timeout waiting for ${what}; lines: ${lines_json(linesHolder!)}`);
}
let linesHolder: string[] | undefined;
function lines_json(l: string[]): string {
    return JSON.stringify(l.slice(-5));
}

/** Empty personal provider store (the #1892 reporter's world): v2 dir with a
 *  valid provider_config.json whose providerRules is []. */
function writeEmptyPersonalStore(sandbox: string): void {
    const zcode = path.join(sandbox, "zcode-data", ".zcode");
    mkdirSync(path.join(zcode, "v2"), { recursive: true });
    writeFileSync(
        path.join(zcode, "v2", "provider_config.json"),
        JSON.stringify({ schemaVersion: 1, config: { providerConfigRules: { providerRules: [] } } }) + "\n",
    );
}

test("mcp-entry serves an idle handshake instead of dying pre-initialize (#1892 empty store, no proxy)", async () => {
    const sandbox = mkdtempSync(path.join(tmpdir(), "zcode-degraded-idle-"));
    try {
        writeEmptyPersonalStore(sandbox);
        const env = sandboxEnv(sandbox, { ZCODE_DATA_BASE_DIR: path.join(sandbox, "zcode-data"), BILI_MCP_DEFAULT_ORIGIN: "http://127.0.0.1:1" });
        const h = spawnEntry(env);
        linesHolder = h.lines;
        try {
            h.send({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } } });
            h.send({ jsonrpc: "2.0", method: "notifications/initialized" });
            h.send({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
            h.send({ jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "compress", arguments: {} } });
            await waitFor(() => h.lines.length >= 3, "initialize + tools/list + tools/call responses");
            const init = byId(h.lines, 1) as { result?: { serverInfo?: { name?: string } } };
            assert.equal(init.result?.serverInfo?.name, "bili");
            const list = byId(h.lines, 2) as { result?: { tools?: unknown[] } };
            assert.deepEqual(list.result?.tools, []);
            const call = byId(h.lines, 3) as { result?: { isError?: boolean; content?: { type: string; text: string }[] } };
            assert.equal(call.result?.isError, true);
            assert.match(call.result?.content?.[0]?.text ?? "", /bili is idle/);
            // Alive until the host closes stdin — the #1892 regression on
            // master was exit(0) BEFORE initialize answered.
            assert.equal(h.child.exitCode, null);
            h.child.stdin!.end();
            assert.equal(await h.exit, 0);
        } finally {
            if (h.child.exitCode === null) h.child.kill();
        }
    } finally {
        rmrf(sandbox);
    }
});

test("mcp-entry routes ordinary proxy calls using ZCode metadata and preserves witness refusals", { timeout: 25000 }, async () => {
    const sandbox = mkdtempSync(path.join(tmpdir(), "zcode-session-mcp-"));
    const zcodeData = path.join(sandbox, "zcode-data");
    const store = path.join(zcodeData, ".zcode", "v2", "provider_config.json");
    const upstream = "https://api.example.com/v1";
    mkdirSync(path.dirname(store), { recursive: true });
    writeFileSync(store, JSON.stringify({
        schemaVersion: 1,
        config: { providerConfigRules: { providerRules: [{ providerId: "fixture", config: { api: { baseUrl: upstream } } }] } },
    }));
    const requests: string[] = [];
    const calls: Array<Record<string, unknown>> = [];
    let storeAtManifest: string | undefined;
    const server = http.createServer(async (req, res) => {
        requests.push(req.url ?? "");
        res.setHeader("content-type", "application/json");
        switch (req.url) {
            case "/__bili/plugin/status?conversationId=zcode&fallback=latest":
                res.statusCode = 404;
                res.end(JSON.stringify({ ok: false }));
                return;
            case "/__bili/plugin/manifest":
                storeAtManifest ??= readFileSync(store, "utf8");
                res.end(JSON.stringify({ tools: { anthropic: [{ name: "compress", description: "fold", input_schema: { type: "object" } }] } }));
                return;
            case "/__bili/plugin/runtime-info":
                req.resume();
                res.end(JSON.stringify({ ok: true }));
                return;
            case "/__bili/plugin/tool": {
                const chunks: Buffer[] = [];
                for await (const chunk of req) chunks.push(chunk as Buffer);
                const call = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
                calls.push(call);
                if (call.conversationId === "unknown") {
                    res.statusCode = 404;
                    res.end(JSON.stringify({ ok: false, error: "unknown plugin conversation (no model request has arrived)" }));
                    return;
                }
                if (call.conversationId === "witness-conflict") {
                    res.statusCode = 409;
                    res.end(JSON.stringify({
                        ok: false, error: "witness conflict", code: "TOOL_CONVERSATION_CONFLICT",
                        witnessSessions: ["parent"], namedSessionLastSeen: 1, witnessLastSeen: 2,
                    }));
                    return;
                }
                res.end(JSON.stringify({ ok: true, result: "done" }));
                return;
            }
            default:
                req.resume();
                res.end(JSON.stringify({ ok: true }));
        }
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const h = spawnEntry(sandboxEnv(sandbox, {
        ZCODE_DATA_BASE_DIR: zcodeData,
        BILLION_CONTEXT_ATTACH: `${origin}/`,
        BILI_MCP_PROXY: "http://127.0.0.1:1",
    }));
    linesHolder = h.lines;
    try {
        h.send({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} });
        h.send({ jsonrpc: "2.0", id: 2, method: "tools/list" });
        await waitFor(() => h.lines.length >= 2, "initialize and tools/list");
        const list = byId(h.lines, 2) as { result?: { tools?: { name: string }[] } };
        assert.equal(list.result?.tools?.[0]?.name, "compress");
        assert.ok(storeAtManifest);
        assert.ok(storeAtManifest.includes(`${origin}/bili/${upstream}`));
        assert.doesNotMatch(storeAtManifest, /x-bili-plugin/);
        assert.match(readFileSync(store, "utf8"), /"x-bili-plugin": "zcode"/);
        const call = (id: number, name: string, args: Record<string, unknown>, meta?: Record<string, unknown>) => {
            h.send({ jsonrpc: "2.0", id, method: "tools/call", params: { name, arguments: args, _meta: meta } });
        };
        call(3, "compress", { conversation_id: "legacy-model-id", end: "m00013" }, {
            session_id: "sess_parent",
            "com.zcode/request-context": { session_id: "sess_parent" },
            threadId: "legacy-thread",
            "claudecode/toolUseId": "legacy-tool-call",
        });
        call(4, "search_context", { conversation_id: "target", query: "needle" }, {
            "com.zcode/request-context": { session_id: "sess_subagent_agent_child" },
        });
        call(5, "compress", {}, { session_id: "sess_unknown" });
        call(6, "compress", {}, { session_id: "sess_witness-conflict" });
        call(7, "compress", { conversation_id: "legacy-id" });
        call(8, "compress", {}, { session_id: "sess_parent", "com.zcode/request-context": { session_id: "sess_child" } });
        call(9, "compress", {}, { session_id: "sess_subagent_agent_" });
        call(10, "compress", {}, { session_id: "subagent_agent_sess_once" });
        await waitFor(() => h.lines.length >= 10, "tool results");
        assert.equal((byId(h.lines, 3).result as { isError?: boolean }).isError, false);
        assert.equal((byId(h.lines, 4).result as { isError?: boolean }).isError, false);
        assert.equal((byId(h.lines, 7).result as { isError?: boolean }).isError, false);
        for (const [id, pattern] of [
            [5, /no model request has arrived/], [6, /witness conflict/], [8, /conflicting.*ZCode.*session.*ID/i],
        ] as const) {
            const result = byId(h.lines, id).result as { isError?: boolean; content?: { text?: string }[] };
            assert.equal(result?.isError, true);
            assert.match(result.content?.[0]?.text ?? "", pattern);
        }
        assert.deepEqual(calls.sort((a, b) => String(a.conversationId).localeCompare(String(b.conversationId))), [
            { conversationId: "child", tool: "search_context", args: { conversation_id: "target", query: "needle" } },
            { conversationId: "legacy-id", tool: "compress", args: {} },
            { conversationId: "parent", tool: "compress", args: { end: "m00013" } },
            { conversationId: "sess_once", tool: "compress", args: {} },
            { conversationId: "subagent_agent_", tool: "compress", args: {} },
            { conversationId: "unknown", tool: "compress", args: {} },
            { conversationId: "witness-conflict", tool: "compress", args: {} },
        ]);
        assert.equal(requests.includes("/__bili/plugin/register"), false);
        assert.ok(requests.includes("/__bili/plugin/runtime-info"));
        assert.deepEqual(requests.filter((url) => url.includes("fallback=latest")), ["/__bili/plugin/status?conversationId=zcode&fallback=latest"]);
        h.child.stdin!.end();
        assert.equal(await h.exit, 0);
    } finally {
        if (h.child.exitCode === null && h.child.signalCode === null) h.child.kill();
        await h.exit;
        server.close();
        server.closeAllConnections();
        rmrf(sandbox);
    }
});

for (const mode of ["legacy discovery", "explicit proxy", "unavailable explicit proxy"] as const) {
    test(`degraded mcp-entry with ${mode}`, { timeout: 25000 }, async () => {
        const sandbox = mkdtempSync(path.join(tmpdir(), "zcode-degraded-proxy-"));
        const unavailable = mode === "unavailable explicit proxy";
        const requests: string[] = [];
        const calls: unknown[] = [];
        const server = http.createServer(async (req, res) => {
            requests.push(req.url ?? "");
            res.setHeader("content-type", "application/json");
            if (req.url === "/__bili/plugin/manifest") {
                res.end(JSON.stringify({ tools: { anthropic: [{ name: "compress", input_schema: { type: "object" } }] } }));
            } else if (req.url === "/__bili/plugin/status?conversationId=zcode&fallback=latest") {
                res.statusCode = unavailable ? 503 : 404;
                res.end(JSON.stringify({ ok: false }));
            } else if (req.url === "/__bili/plugin/tool") {
                const chunks: Buffer[] = [];
                for await (const chunk of req) chunks.push(chunk as Buffer);
                calls.push(JSON.parse(Buffer.concat(chunks).toString("utf8")));
                res.end(JSON.stringify({ ok: true, result: "done" }));
            } else {
                req.resume();
                res.statusCode = 404;
                res.end(JSON.stringify({ ok: false }));
            }
        });
        let fallbackHits = 0;
        const fallback = http.createServer((req, res) => {
            fallbackHits++;
            req.resume();
            res.setHeader("content-type", "application/json");
            res.end(JSON.stringify({ ok: true, tools: { anthropic: [{ name: "compress" }] } }));
        });
        await Promise.all([server, fallback].map((listener) => new Promise<void>((resolve) => listener.listen(0, "127.0.0.1", resolve))));
        const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
        const fallbackOrigin = `http://127.0.0.1:${(fallback.address() as AddressInfo).port}`;
        writeEmptyPersonalStore(sandbox);
        const h = spawnEntry(sandboxEnv(sandbox, {
            ZCODE_DATA_BASE_DIR: path.join(sandbox, "zcode-data"),
            BILI_MCP_PROXY: mode === "legacy discovery" ? origin : fallbackOrigin,
            BILI_MCP_DEFAULT_ORIGIN: fallbackOrigin,
            ...(mode === "legacy discovery" ? {} : { BILLION_CONTEXT_ATTACH: origin }),
            ...(unavailable ? { BILI_CONVERSATION_ID: "stale" } : {}),
        }));
        linesHolder = h.lines;
        try {
            h.send({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} });
            h.send({ jsonrpc: "2.0", id: 2, method: "tools/list" });
            h.send({ jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "compress", arguments: {} } });
            await waitFor(() => h.lines.length >= 3, "initialize and degraded tool responses");
            const list = byId(h.lines, 2) as { result?: { tools?: { name?: string }[] } };
            assert.deepEqual(list.result?.tools?.map((tool) => tool.name), unavailable ? [] : ["compress"]);
            const call = byId(h.lines, 3).result as { isError?: boolean; content?: { text?: string }[] };
            assert.equal(call.isError, unavailable);
            if (unavailable) assert.match(call.content?.[0]?.text ?? "", /bili is idle/);
            assert.deepEqual(calls, unavailable ? [] : [{ tool: "compress", args: {} }]);
            assert.equal(requests.includes("/__bili/plugin/register"), false);
            assert.equal(fallbackHits, 0);
            h.child.stdin!.end();
            assert.equal(await h.exit, 0);
        } finally {
            if (h.child.exitCode === null && h.child.signalCode === null) h.child.kill();
            await h.exit;
            for (const listener of [server, fallback]) {
                listener.close();
                listener.closeAllConnections();
            }
            rmrf(sandbox);
        }
    });
}
