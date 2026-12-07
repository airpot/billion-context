import { once } from "node:events";
import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defaultConfig } from "acp-kernel";
import { setLogCapture } from "../src/logger.ts";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";

process.env.BILI_ADVISORY_CHECK = "0";
process.env.BILI_RELEASE_NOTES_CHECK = "0";

test("sidecar exit handler logs its state and is removed when the server closes", async () => {
    const before = new Set(process.listeners("exit"));
    const lines: string[] = [];
    setLogCapture((level, message) => { if (level === "info") lines.push(message); });
    const server = await startServer({
        port: 0, host: "127.0.0.1", upstream: "http://127.0.0.1:9", routes: {},
        modelContextLimit: 200_000, kernelConfig: defaultConfig(200_000),
        compress: { injectTool: false, injectNudge: false }, promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session", log: true, debug: false, passthrough: false,
        autoUpdate: false, mitm: { enabled: false, domains: [] },
    } as ProxyOptions);
    try {
        if (!server.listening) await once(server, "listening");
        const added = process.listeners("exit").filter((listener) => !before.has(listener) && listener.name === "onExit");
        assert.equal(added.length, 1);
        (added[0] as (code: number) => void)(7);
        assert.ok(lines.some((line) => line.includes("process exiting (code 7; NO graceful shutdown started")));
    } finally {
        if (server.listening) {
            const closed = once(server, "close");
            server.close();
            server.closeAllConnections();
            await closed;
        }
        setLogCapture(null);
    }
    assert.equal(process.listeners("exit").some((listener) => !before.has(listener) && listener.name === "onExit"), false);
});

test("unexpected process exit records its final diagnostic", (t) => {
    const dir = mkdtempSync(join(tmpdir(), "bili-exit-lifecycle-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const file = join(dir, "bili.log");
    const script = `
        import { startServer } from './src/server.ts';
        import { defaultConfig } from 'acp-kernel';
        const server = await startServer({
            port: 0, host: '127.0.0.1', upstream: 'http://127.0.0.1:9', routes: {},
            modelContextLimit: 200000, kernelConfig: defaultConfig(200000),
            compress: { injectTool: false, injectNudge: false }, promptCache: { routing: 'auto' },
            sessionHeader: 'x-acp-session', log: true, logFile: process.argv[1], debug: false,
            passthrough: false, autoUpdate: false, mitm: { enabled: false, domains: [] },
        });
        if (!server.listening) await new Promise(resolve => server.once('listening', resolve));
        process.exit(7);
    `;
    const child = spawnSync(process.execPath, [
        "--import", "./node_modules/.cache/bili-node24-deep-20261205/loopback-only-preload.mjs",
        "--import", "./tests/preload-test-env.mjs", "--import", "./tests/preload-storage-baseline.mjs",
        "--import", "tsx", "--input-type=module", "-e", script, file,
    ], { cwd: process.cwd(), env: { ...process.env, BILI_PERSIST: "0", BILI_ADVISORY_CHECK: "0", BILI_RELEASE_NOTES_CHECK: "0" }, encoding: "utf8", timeout: 20_000 });
    assert.equal(child.status, 7, child.stderr);
    assert.match(readFileSync(file, "utf8"), /process exiting \(code 7; NO graceful shutdown started/);
});
