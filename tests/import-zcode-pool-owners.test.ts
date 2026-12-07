import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { importOwners } from "../scripts/import-zcode-pool-owners.js";
import { createStorageCodec } from "../src/encrypt.js";

function fixture(t: TestContext) {
    const root = mkdtempSync(join(tmpdir(), "bili-import-owners-"));
    const servers: Server[] = [];
    t.after(async () => {
        await Promise.all(servers.map((server) => new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
        })));
        rmSync(root, { recursive: true, force: true });
    });
    const sessionsDir = join(root, "sessions");
    const staging = join(root, "staging");
    mkdirSync(sessionsDir);
    mkdirSync(staging);
    return {
        root, staging, servers, sessionsDir, shard: "original", output: join(staging, "routes.json"),
        indexFile: join(sessionsDir, "index.db"), pluginConversations: join(root, "plugin-conversations.json"),
    };
}

type Fixture = ReturnType<typeof fixture>;
const fakeBody = "synthetic-body-must-stay-in-snapshot";
const derived = (id: string) => `pfa-${createHash("sha256").update(`legacy:${id}`).digest("hex").slice(0, 16)}`;
const flat = (id: string) => createHash("sha256").update(id).digest("hex").slice(0, 24);

function makeIndex(file: string): DatabaseSync {
    const db = new DatabaseSync(file);
    db.exec(`
        CREATE TABLE sessions (session_id TEXT PRIMARY KEY, label TEXT, updated_at INTEGER, metadata_json TEXT);
        CREATE TABLE conversations (namespace TEXT, conversation_id TEXT, session_id TEXT,
            PRIMARY KEY (namespace, conversation_id));
        CREATE TABLE kv_store (namespace TEXT, key TEXT, value_json TEXT, PRIMARY KEY (namespace, key));
    `);
    return db;
}

function port(server: Server): number {
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    return address.port;
}

async function serveColdFixture(t: TestContext, input: Fixture, aliases: ReadonlyMap<string, string>) {
    const host = "127.0.0.1";
    const original = createServer((req, res) => {
        if (req.url === "/__bili/health") return res.end('{"ok":true}');
        const key = new URL(req.url!, `http://${host}`).searchParams.get("conversationId") ?? "";
        const db = new DatabaseSync(input.indexFile, { readOnly: true });
        try {
            const row = db.prepare("SELECT session_id FROM sessions WHERE session_id = ?").get(aliases.get(key) ?? key);
            if (!row) return res.writeHead(404).end();
            res.end(JSON.stringify({ id: row.session_id }));
        } finally {
            db.close();
        }
    });
    const spare = createServer((req, res) => req.url === "/__bili/health" ? res.end('{"ok":true}') : res.writeHead(418).end());
    const servers = input.servers;
    servers.push(original, spare);
    await Promise.all(servers.map((server) => once(server.listen(0, host), "listening")));
    const config = join(input.root, "fixture-gateway.json");
    writeFileSync(config, JSON.stringify({ port: 0, routesFile: input.output,
        shards: [{ id: "empty", port: port(spare) }, { id: input.shard, port: port(original) }] }));
    const entry = new URL("../scripts/zcode-session-pool.ts", import.meta.url);
    entry.searchParams.set("fixture", input.root);
    const argv = process.argv;
    const signals = ["SIGINT", "SIGTERM"] as const;
    const listeners = signals.map((signal) => process.listeners(signal));
    const listening = channel("tracing:net.server.listen:asyncStart");
    const capture = (message: unknown) => servers.push((message as { server: Server }).server);
    listening.subscribe(capture);
    try {
        process.argv = [process.execPath, entry.pathname, config];
        await import(entry.href);
    } finally {
        process.argv = argv;
        listening.unsubscribe(capture);
        signals.forEach((signal, index) => {
            for (const listener of process.listeners(signal)) {
                if (!listeners[index].includes(listener)) process.off(signal, listener);
            }
        });
    }
    assert.equal(servers.length, 3);
    const gateway = servers[2];
    if (!gateway.listening) await once(gateway, "listening", { signal: t.signal });
    return { gateway: port(gateway), original };
}

test("imports persisted identities and an unopened gateway routes cold reads to the original shard", { timeout: 10_000 }, async (t) => {
    const f = fixture(t);
    const canonical = derived("original-session");
    const plugin = (sessionId: string, lastSeen: number) => ({ sessionId, lastSeen });
    const db = makeIndex(f.indexFile);
    const put = db.prepare("INSERT INTO sessions VALUES (?, ?, 10, ?)");
    put.run("original-session", "display-only-in-sqlite", JSON.stringify({ handoffResponse: fakeBody }));
    put.run("second-session", null, '{"canonicalId":"pfa-saved"}');
    put.run("pfa-native", null, '{"canonicalId":"ignored-on-pfa"}');
    put.run("__proto__", null, "{}");
    const bind = db.prepare("INSERT INTO conversations VALUES (?, ?, ?)");
    bind.run("zcode", "wire-alias", "original-session");
    bind.run("proxy", "wire-alias", "original-session");
    bind.run("zcode", "file-wins", "original-session");
    bind.run("zcode", "kv-wins", "original-session");
    bind.run("zcode", "kv-tie", "original-session");
    bind.run("proxy", "deleted-sql", "absent");
    const kv = db.prepare("INSERT INTO kv_store VALUES (?, ?, ?)");
    kv.run("plugin-conversations", "table", JSON.stringify({
        "file-wins": plugin("second-session", 1), "kv-wins": plugin("original-session", 2),
        "kv-tie": plugin("original-session", 3), "original-session": plugin("second-session", 9),
        "deleted-plugin": plugin("absent", 1), "plugin-only": plugin("original-session", 1),
    }));
    kv.run("other", "table", fakeBody);
    db.close();
    writeFileSync(f.pluginConversations, JSON.stringify({
        "file-wins": plugin("original-session", 2), "kv-wins": plugin("second-session", 1),
        "kv-tie": plugin("second-session", 3), "file-only": { sessionId: "original-session" },
    }));
    writeFileSync(join(f.sessionsDir, `${flat("flat-session")}.json`), JSON.stringify({
        id: "flat-session", version: 1, savedAt: 1, label: "legacy-label", state: { blocks: [] }, messages: [fakeBody],
    }));
    const coldRecords = `${f.sessionsDir}-cold`;
    mkdirSync(join(coldRecords, "responses"), { recursive: true });
    const cold = { id: "cold-envelope", version: 3, savedAt: 2, state: { blocks: [] },
        metadata: { canonicalId: "pfa-envelope" }, meta: { protocol: "responses", upstreamOrigin: "https://example.invalid" },
        messages: [fakeBody.repeat(200)] };
    const compressed = createStorageCodec({ compress: true })!.encode(JSON.stringify({ ...cold, payload: cold }));
    assert.equal(Buffer.from(compressed).subarray(0, 9).toString(), "BILIZSTD1");
    writeFileSync(join(coldRecords, "responses", `example.invalid_${flat(cold.id)}.fb.json`), compressed);
    writeFileSync(join(f.sessionsDir, `${flat(cold.id)}.content-store.json`), fakeBody);
    const originalDb = readFileSync(f.indexFile);
    const originalPluginFile = readFileSync(f.pluginConversations);

    const aliases = new Map([canonical, "wire-alias", "file-wins", "kv-wins", "kv-tie", "file-only", "plugin-only"]
        .map((id) => [id, "original-session"]));
    const expected = ["original-session", "second-session", "pfa-saved", "pfa-native", "__proto__", derived("__proto__"),
        "flat-session", derived("flat-session"), "legacy-label", cold.id, "pfa-envelope", ...aliases.keys()];
    assert.deepEqual(importOwners(f), { status: "staged", sessions: 6, routes: expected.length,
        issues: { pluginSelfBindings: 1, unknownBindings: 2 } });
    const routes = readFileSync(f.output, "utf8");
    assert.deepEqual(JSON.parse(routes), Object.fromEntries(expected.map((id) => [id, f.shard])));
    assert.ok(!routes.includes(fakeBody));
    assert.deepEqual(readdirSync(f.staging), ["routes.json"]);
    assert.deepEqual(importOwners(f).issues, { outputExists: 1 });
    assert.equal(readFileSync(f.output, "utf8"), routes);
    assert.deepEqual(readFileSync(f.indexFile), originalDb);
    assert.deepEqual(readFileSync(f.pluginConversations), originalPluginFile);

    const { gateway, original } = await serveColdFixture(t, f, aliases);
    for (const id of ["original-session", canonical, "wire-alias", "plugin-only"]) {
        const response = await fetch(`http://127.0.0.1:${gateway}/__bili/plugin/status?conversationId=${id}`, { signal: t.signal });
        assert.equal(response.status, 200);
        assert.equal(response.headers.get("x-bili-pool-shard"), f.shard);
        assert.deepEqual(await response.json(), { id: "original-session" });
    }
    const miss = await fetch(`http://127.0.0.1:${gateway}/__bili/plugin/status?conversationId=deleted-plugin`, { signal: t.signal });
    assert.equal(miss.status, 404);
    assert.deepEqual(await miss.json(), { ok: false, error: { type: "pool_unknown_session" } });

    await new Promise<void>((resolve) => {
        original.close(() => resolve());
        original.closeAllConnections();
    });
    const unavailable = await fetch(`http://127.0.0.1:${gateway}/__bili/plugin/status?conversationId=wire-alias`, { signal: t.signal });
    assert.equal(unavailable.status, 503);
    assert.equal(unavailable.headers.get("retry-after"), "1");
    assert.deepEqual(await unavailable.json(), { ok: false, error: { type: "pool_shard_unavailable" } });
    assert.equal(readFileSync(f.output, "utf8"), routes);
});

test("blocks ambiguous keys and damaged identity carriers before staging", (t) => {
    const f = fixture(t);
    const db = makeIndex(f.indexFile);
    db.exec(`INSERT INTO sessions VALUES ('one', NULL, 1, '{"canonicalId":"pfa-clash"}'),
        ('two', NULL, 1, '{"canonicalId":"pfa-clash"}'), ('damaged', NULL, 1, '{');
        INSERT INTO conversations VALUES ('ns1', 'foreign', 'one'), ('ns2', 'foreign', 'two'),
        ('ns1', 'overlap', 'one'), ('ns2', 'overlap', 'unknown');
        INSERT INTO kv_store VALUES ('plugin-conversations', 'table', '{');
        INSERT INTO sessions VALUES ('duplicate', NULL, 1, '{"canonicalId":"old","canonicalId":"new"}');`);
    db.prepare("INSERT INTO conversations VALUES (?, ?, ?)").run("ns1", "would-truncate\u0000tail", "one");
    db.close();
    writeFileSync(f.pluginConversations, '{"bad":{"sessionId":"one","lastSeen":null}}');
    writeFileSync(join(f.sessionsDir, "damaged.json"), "{");
    const encrypted = createStorageCodec({ key: Buffer.alloc(32, 7) })!.encode("{}");
    writeFileSync(join(f.sessionsDir, "encrypted.json"), encrypted);
    const report = importOwners(f);
    assert.equal(report.status, "blocked");
    assert.deepEqual(report.issues, { corruptBindings: 4, corruptPluginTable: 1, corruptEnvelopes: 1,
        encryptedEnvelopes: 1, conflictingKeys: 3, unknownBindings: 1 });
    assert.deepEqual(readdirSync(f.staging), []);
});

test("blocks a snapshot with uncheckpointed WAL and creates no SQLite sidecar", (t) => {
    const f = fixture(t);
    const source = makeIndex(join(f.root, "wal-source.db"));
    try {
        source.exec("PRAGMA journal_mode=WAL; INSERT INTO sessions VALUES ('wal-only', NULL, 1, '{}')");
        writeFileSync(f.indexFile, readFileSync(join(f.root, "wal-source.db")));
        writeFileSync(`${f.indexFile}-wal`, readFileSync(join(f.root, "wal-source.db-wal")));
        const report = importOwners({ ...f, pluginConversations: undefined });
        assert.equal(report.status, "blocked");
        assert.deepEqual(report.issues, { uncheckpointedIndex: 1 });
        assert.deepEqual(readdirSync(f.sessionsDir).sort(), ["index.db", "index.db-wal"]);
        assert.equal(existsSync(f.output), false);
    } finally {
        source.close();
    }
});
