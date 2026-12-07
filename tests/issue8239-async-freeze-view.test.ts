import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createContentStore, createInitialState, storeOriginal, type CoreMessage } from "acp-kernel";
import { recordToLegacyView } from "../src/persist.ts";
import { setLogCapture } from "../src/logger.ts";
import { lazyContentStore, lazyMetadata } from "../src/session.ts";
import { openBackend, type StorageBackend } from "../src/storage/backend.ts";
import { openSqliteDatabase } from "../src/storage/driver.ts";
import type { LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import { recordSidecarInstance, storageStatusWire, _resetStorageRuntimeStatusForTest } from "../src/storage/runtime-status.ts";

function message(text: string): CoreMessage {
    return { id: "m1", role: "user", contentType: "text", text } as CoreMessage;
}
function view(id: string): LegacySessionLike {
    return {
        id, createdAt: 1, lastSeen: 2, meta: { protocol: "anthropic" }, stats: { requests: 1 },
        metadata: { nested: { revision: 1 } },
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessages: [message("initial")], lastMessagesFolded: false,
    };
}
function queue(shadow: UnifiedShadow): Promise<void> {
    return (shadow as unknown as { queueTail: Promise<void> }).queueTail;
}
function wrapped(backend: StorageBackend, ingest: StorageBackend["ingestSession"]): StorageBackend {
    return new Proxy(backend, { get(target, key) { return key === "ingestSession" ? ingest : Reflect.get(target, key); } });
}
async function fixture(run: (dir: string, backend: StorageBackend) => Promise<void>): Promise<void> {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-8239-"));
    const backend = await openBackend("sqlite", path.join(dir, "index.db"));
    try { await run(dir, backend); } finally { await backend.close(); fs.rmSync(dir, { recursive: true, force: true }); }
}

test("queued view freezes raw tail, lazy metadata and lazy CCR before backend awaits", async () => {
    await fixture(async (_dir, backend) => {
        const source = view("freeze");
        const nested = { revision: 1 };
        source.metadata = lazyMetadata(source.id, {}, () => ({ nested }));
        source.blockContents.set("orphan", { one: null, full: { text: "original orphan", count: 1 } });
        const ccr = storeOriginal(createContentStore(), { ref: "m00001", rawId: "m1", text: "original", kind: "tool", tokens: 1, head: "original" });
        const liveCcr = lazyContentStore(source.id, () => ccr);
        const tail = { lastMessages: [message("raw initial")], lastMessagesFolded: false };
        let calls = 0;
        const delayed = wrapped(backend, async (...args) => {
            calls++;
            tail.lastMessages[0].text = "raw changed";
            tail.lastMessages.push(message("appended"));
            nested.revision = 2;
            source.blockContents.get("orphan")!.full.text = "changed orphan";
            ccr.byRef.m00001.head = "changed";
            ccr.byHash[ccr.byRef.m00001.hash] = "changed";
            return backend.ingestSession(...args);
        });
        const shadow = UnifiedShadow.fromBackend("shadow", delayed, (r) => r as LegacySessionLike);
        shadow.record(source, tail, liveCcr);
        await queue(shadow);
        assert.equal(calls, 1);
        assert.equal(shadow.stats.verifySamples, 1);
        assert.equal(shadow.stats.verifyOk, 1);
        assert.equal(shadow.stats.verifyDrift, 0);
        assert.equal(shadow.driftedSessions.has(source.id), false);
        assert.notEqual(await backend.ingestWatermark(source.id), null);
        const saved = await shadow.viewForAsync(source.id);
        assert.equal(saved?.lastMessages?.[0].text, "raw initial");
        assert.equal((saved?.metadata.nested as { revision: number }).revision, 1);
        assert.equal(saved?.blockContents.get("orphan")?.full.text, "original orphan");
        assert.equal((saved?.contentStore?.byRef.m00001 as { head: string }).head, "original");
    });
});

test("first backend await cannot change the queued commit generation", async () => {
    await fixture(async (_dir, backend) => {
        const source = view("first-await");
        const delayed = new Proxy(backend, {
            get(target, key) {
                if (key === "primeIngestTrust") return async (id: string) => {
                    source.lastMessages![0].text = "changed during first await";
                    (source.metadata.nested as { revision: number }).revision = 2;
                    await target.primeIngestTrust(id);
                };
                return Reflect.get(target, key);
            },
        });
        const shadow = UnifiedShadow.fromBackend("shadow", delayed, (r) => r as LegacySessionLike);
        shadow.record(source);
        await queue(shadow);
        const saved = await shadow.viewForAsync(source.id);
        assert.equal(saved?.lastMessages?.[0].text, "initial");
        assert.equal((saved?.metadata.nested as { revision: number }).revision, 1);
        assert.equal(shadow.stats.verifyOk, 1);
        assert.equal(shadow.stats.verifyDrift, 0);
    });
});

test("real stored corruption remains detectable", async () => {
    await fixture(async (dir, backend) => {
        const source = view("corrupt");
        const corrupt = wrapped(backend, async (...args) => {
            const result = await backend.ingestSession(...args);
            const db = openSqliteDatabase(path.join(dir, "index.db")).db;
            try {
                const row = db.prepare("SELECT content_hash FROM messages WHERE session_id = ? LIMIT 1").get(source.id) as { content_hash: string };
                const bytes = Buffer.from(JSON.stringify(message("corrupted")));
                db.prepare("UPDATE content SET bytes = ?, byte_len = ? WHERE hash = ?").run(bytes, bytes.length, row.content_hash);
            } finally { db.close(); }
            return result;
        });
        const shadow = UnifiedShadow.fromBackend("shadow", corrupt, (r) => r as LegacySessionLike);
        shadow.record(source);
        await queue(shadow);
        assert.equal(shadow.stats.verifySamples, 1);
        assert.equal(shadow.stats.verifyDrift, 1);
        assert.equal(shadow.driftedSessions.has(source.id), true);
        assert.equal(await backend.ingestWatermark(source.id), null);
        recordSidecarInstance(shadow);
        try {
            assert.equal(storageStatusWire().ingestFailures, 0);
            assert.match(storageStatusWire().sidecarLastError ?? "", /digest drift/);
        } finally { _resetStorageRuntimeStatusForTest(); }
    });
});

test("queued jobs capture at record call", async () => {
    await fixture(async (_dir, backend) => {
        let release!: () => void;
        let entered!: () => void;
        const gate = new Promise<void>((r) => { release = r; });
        const started = new Promise<void>((r) => { entered = r; });
        let calls = 0;
        const delayed = wrapped(backend, async (...args) => {
            if (++calls === 1) { entered(); await gate; }
            return backend.ingestSession(...args);
        });
        const shadow = UnifiedShadow.fromBackend("shadow", delayed, (r) => r as LegacySessionLike);
        const second = view("second");
        shadow.record(view("first"));
        await started;
        shadow.record(second);
        second.lastMessages![0].text = "before job start";
        release();
        await queue(shadow);
        assert.equal((await shadow.viewForAsync("second"))?.lastMessages?.[0].text, "initial");
        assert.equal(shadow.stats.verifyOk, 2);
        assert.equal(shadow.stats.verifyDrift, 0);
    });
});

test("real adapter seals each save before a blocked queue with raw tail, lazy CCR and Map", async () => {
    await fixture(async (_dir, backend) => {
        let release!: () => void;
        let entered!: () => void;
        const gate = new Promise<void>((resolve) => { release = resolve; });
        const started = new Promise<void>((resolve) => { entered = resolve; });
        const committed: unknown[] = [];
        let calls = 0;
        let shadow!: UnifiedShadow;
        const delayed = wrapped(backend, async (...args) => {
            const call = ++calls;
            if (call === 1) { entered(); await gate; }
            const result = await backend.ingestSession(...args);
            if (call > 1) {
                const saved = await shadow.viewForAsync("queued-real");
                committed.push({
                    text: saved?.lastMessages?.[0].text,
                    revision: (saved?.metadata.nested as { revision: number }).revision,
                    orphan: saved?.blockContents.get("orphan")?.full.text,
                    ccr: (saved?.contentStore?.byRef.m00001 as { head: string }).head,
                });
            }
            return result;
        });
        shadow = UnifiedShadow.fromBackend("shadow", delayed, (record) => {
            const loaded = recordToLegacyView(record);
            assert.ok(loaded?.blockContents instanceof Map);
            return loaded;
        });
        const record = {
            id: "queued-real", createdAt: 1, savedAt: 2, meta: { protocol: "anthropic" }, stats: { requests: 1 },
            metadata: { nested: { revision: 1 } }, state: createInitialState(),
            blockContents: { orphan: { one: null, full: { text: "orphan-1", count: 1 } } },
        };
        const blocker = { ...record, id: "blocker", state: createInitialState() };
        const tail = { lastMessages: [message("tail-1")], lastMessagesFolded: false };
        const ccr = storeOriginal(createContentStore(), { ref: "m00001", rawId: "m1", text: "original", kind: "tool", tokens: 1, head: "ccr-1" });
        const lazyCcr = lazyContentStore(record.id, () => ccr);
        shadow.record(blocker);
        await started;
        shadow.record(record, tail, lazyCcr);
        record.metadata.nested.revision = 2;
        record.blockContents.orphan.full.text = "orphan-2";
        tail.lastMessages[0].text = "tail-2";
        ccr.byRef.m00001.head = "ccr-2";
        shadow.record(record, tail, lazyCcr);
        record.metadata.nested.revision = 3;
        record.blockContents.orphan.full.text = "orphan-3";
        tail.lastMessages[0].text = "tail-3";
        ccr.byRef.m00001.head = "ccr-3";
        release();
        await queue(shadow);
        assert.deepEqual(committed, [
            { text: "tail-1", revision: 1, orphan: "orphan-1", ccr: "ccr-1" },
            { text: "tail-2", revision: 2, orphan: "orphan-2", ccr: "ccr-2" },
        ]);
        assert.equal(shadow.stats.verifyDrift, 0);
    });
});

test("real adapter normalizes captured blocks without mutating the source", async () => {
    await fixture(async (_dir, backend) => {
        const state = createInitialState();
        state.blocks.push({
            blockId: "b1", runId: "r1", tier: 1, summary: "summary", directMessageIds: ["acp_turn_sep_1", "m1"],
            effectiveMessageIds: ["acp_turn_sep_1", "m1"], directBlockIds: [], compressedTokens: 1,
            createdAt: 1, survivedCount: 1, generation: "young", active: true,
        });
        const source = { id: "source-isolation", createdAt: 1, savedAt: 2, meta: {}, stats: {}, metadata: {}, state, blockContents: {} };
        const shadow = UnifiedShadow.fromBackend("shadow", backend, recordToLegacyView);
        shadow.record(source);
        assert.deepEqual(state.blocks[0].directMessageIds, ["acp_turn_sep_1", "m1"]);
        await queue(shadow);
        assert.deepEqual(state.blocks[0].effectiveMessageIds, ["acp_turn_sep_1", "m1"]);
        const saved = await shadow.viewForAsync(source.id);
        assert.deepEqual(saved?.state.blocks[0].directMessageIds, ["m1"]);
        assert.deepEqual(saved?.state.blocks[0].effectiveMessageIds, ["m1"]);
    });
});

test("snapshot failure is reported in queue order and does not write or verify", async () => {
    await fixture(async (_dir, backend) => {
        let release!: () => void;
        let entered!: () => void;
        const gate = new Promise<void>((resolve) => { release = resolve; });
        const started = new Promise<void>((resolve) => { entered = resolve; });
        const events: string[] = [];
        let calls = 0;
        const delayed = wrapped(backend, async (...args) => {
            if (++calls === 1) { entered(); await gate; }
            else events.push("next-ingest");
            return backend.ingestSession(...args);
        });
        const shadow = UnifiedShadow.fromBackend("shadow", delayed, (r) => r as LegacySessionLike);
        const bad = view("bad-order");
        bad.metadata.callback = () => 1;
        setLogCapture((level, message) => { if (level === "warn" && message.includes("phase=snapshot")) events.push("snapshot-failure"); });
        try {
            shadow.record(view("blocker"));
            await started;
            shadow.record(bad);
            shadow.record(view("after-failure"));
            assert.deepEqual(events, []);
            release();
            await queue(shadow);
            assert.deepEqual(events, ["snapshot-failure", "next-ingest"]);
            assert.equal(shadow.ingestFailures, 0);
            assert.equal(await backend.getSessionRow("bad-order"), null);
            assert.equal(shadow.stats.verifySamples, 2);
            assert.equal(shadow.stats.verifyDrift, 0);
        } finally { release(); setLogCapture(null); }
    });
});

test("uncloneable view fails loudly without write or false verification", async () => {
    await fixture(async (_dir, backend) => {
        const source = view("uncloneable");
        source.metadata.callback = () => 1;
        const shadow = UnifiedShadow.fromBackend("shadow", backend, (r) => r as LegacySessionLike);
        shadow.record(source);
        await queue(shadow);
        assert.equal(shadow.ingestFailures, 1);
        assert.match(shadow.stats.lastError ?? "", /snapshot/);
        assert.equal(shadow.stats.verifySamples, 0);
        assert.equal(shadow.stats.verifyDrift, 0);
        assert.equal(await backend.getSessionRow(source.id), null);
        delete source.metadata.callback;
        shadow.record(source);
        await queue(shadow);
        assert.equal(shadow.ingestFailures, 0);
        assert.equal(shadow.stats.verifyOk, 1);
    });
});
