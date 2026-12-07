import { after, test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { CompressionBlock, CoreMessage } from "acp-kernel";
import { SqliteBackend } from "../src/storage/backend.ts";
import { openSqliteDatabase } from "../src/storage/driver.ts";
import { planIngest, type LegacySessionLike } from "../src/storage/ingest.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import { UnifiedStore } from "../src/storage/store.ts";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "bili-batched-verify-"));
process.env.BILI_CONFIG_FILE = path.join(root, "no-config.json");
process.env.BILI_PERSIST_ZSTD = "0";
after(() => fs.rmSync(root, { recursive: true, force: true }));

function message(i: number): CoreMessage {
    return { id: `raw-${i}`, role: "user", contentType: "text", text: `message ${i}` };
}

function session(): LegacySessionLike {
    const blocks: CompressionBlock[] = Array.from({ length: 70 }, (_, i) => ({
        blockId: `b${i + 1}`, runId: `run-${i}`, tier: 1, summary: `summary ${i}`,
        directMessageIds: [], effectiveMessageIds: [], directBlockIds: [],
        compressedTokens: 10, createdAt: 1_700_000_000_000, survivedCount: 1,
        generation: "young", active: i % 3 !== 0,
    }));
    const messages = Array.from({ length: 80 }, (_, i) => message(i));
    messages[69] = {
        ...messages[69],
        rawOpenaiContent: { type: "image_url", image_url: { url: `data:image/png;base64,${"QUJD".repeat(700)}` } },
    } as CoreMessage;
    const blockContents: LegacySessionLike["blockContents"] = new Map(
        [...blocks].reverse().map((b) => [b.blockId, { one: null, full: { text: `original ${b.blockId}`, count: 2 } }]),
    );
    blockContents.set("b-orphan", { one: null, full: { text: "retained orphan", count: 1 } });
    return {
        id: "batched-session", createdAt: 1_700_000_000_000, lastSeen: 1_700_000_000_500,
        meta: { protocol: "responses" }, stats: { requests: 1 }, metadata: {},
        state: {
            blocks,
            messageRefs: { byRaw: { ghost: "m00001", protected: "BLOCKED" }, byRef: { m00001: "ghost" } },
            nextBlockId: 71, nextRunId: 71,
        },
        blockContents, lastMessages: messages, lastMessagesFolded: false,
        pluginSnapshot: [messages[75], messages[1], messages[75], messages[40]],
    };
}

function fixture(t: TestContext, asyncLane = false) {
    const dir = fs.mkdtempSync(path.join(root, "case-"));
    const dbPath = path.join(dir, "index.db");
    const store = UnifiedStore.open(dbPath);
    const load = (record: unknown) => record as LegacySessionLike;
    // Exercise the network facade's queue against the real SQLite contract adapter.
    const shadow = Reflect.construct(UnifiedShadow, ["shadow", asyncLane ? null : store, load, asyncLane ? new SqliteBackend(store) : undefined]) as UnifiedShadow;
    let closed = false;
    const close = async () => {
        if (!closed) {
            closed = true;
            await shadow.closeAsync();
        }
    };
    t.after(async () => {
        await close();
        fs.rmSync(dir, { recursive: true, force: true });
    });
    return { store, shadow, dbPath, close, view: session() };
}

function changeBeforeRead(t: TestContext, store: UnifiedStore, dbPath: string, mutate: (db: ReturnType<typeof openSqliteDatabase>["db"]) => void): void {
    const getSessionRow = store.getSessionRow.bind(store);
    let changed = false;
    t.mock.method(store, "getSessionRow", (id: string) => {
        if (!changed) {
            changed = true;
            const { db } = openSqliteDatabase(dbPath);
            try { mutate(db); } finally { db.close(); }
        }
        return getSessionRow(id);
    });
}

for (const asyncLane of [false, true]) {
    test(`sampled verification bounds reads and preserves live contents (${asyncLane ? "async" : "sync"})`, async (t) => {
        const { store, shadow, view, close } = fixture(t, asyncLane);
        store.ingestSession(planIngest({ ...view, pluginSnapshot: undefined, lastMessages: Array.from({ length: 200 }, (_, i) => message(i + 1000)) }));
        const originalContents = structuredClone(view.blockContents);
        const messageReads: { requested: number[] | undefined; returned: number }[] = [];
        const blockReads: { limit: number | undefined; returned: number }[] = [];
        const getMessages = store.getMessages.bind(store);
        const getBlocks = store.getBlocks.bind(store);
        t.mock.method(store, "getMessages", (id: string, opts?: Parameters<UnifiedStore["getMessages"]>[1]) => {
            const rows = getMessages(id, opts);
            messageReads.push({ requested: opts?.seqs ? [...opts.seqs] : undefined, returned: rows.length });
            return rows;
        });
        t.mock.method(store, "getBlocks", (id: string, opts?: Parameters<UnifiedStore["getBlocks"]>[1]) => {
            const rows = getBlocks(id, opts);
            blockReads.push({ limit: opts?.limit, returned: rows.length });
            return rows;
        });
        shadow.record(view);
        if (asyncLane) await close();
        assert.equal(shadow.stats.verifyOk, 1, shadow.stats.lastError ?? "sample must pass");
        assert.equal(shadow.stats.verifyDrift, 0);
        assert.deepEqual(view.blockContents, originalContents);
        assert.ok(messageReads.length >= 3 && blockReads.length >= 3);
        assert.ok(messageReads.every((r) => r.requested && r.requested.length <= 32 && r.returned <= 32));
        assert.equal(messageReads.reduce((n, r) => n + r.returned, 0), 80, "only referenced messages are hydrated");
        assert.ok(blockReads.every((r) => r.limit === 32 && r.returned <= 32));
    });
}

test("a changed message beyond the first batch trips drift and clears the watermark", (t) => {
    const { store, shadow, dbPath, view } = fixture(t);
    changeBeforeRead(t, store, dbPath, (db) => {
        const row = db.prepare("SELECT content_hash FROM messages WHERE session_id = ? AND msg_id = ?").get(view.id, "raw-70") as { content_hash: string };
        db.prepare("UPDATE content SET bytes = ? WHERE hash = ?").run(Buffer.from(JSON.stringify({ ...message(70), text: "changed" })), row.content_hash);
    });
    shadow.record(view);
    assert.equal(shadow.stats.verifyDrift, 1, shadow.stats.lastError ?? "changed content must drift");
    assert.equal(store.ingestWatermark(view.id), null);
    assert.ok(shadow.driftedSessions.has(view.id));
});

test("later block batches detect changed, missing and extra block contents", (t) => {
    for (const kind of ["changed", "missing", "extra"] as const) {
        const { store, shadow, dbPath, view } = fixture(t);
        changeBeforeRead(t, store, dbPath, (db) => {
            if (kind === "changed") {
                // Ruling 7439-2: fresh rows are self-contained — readers prefer
                // blocks.summary_bytes over the content table, so the tamper must
                // land on the inline bytes (a content-row tamper only matters for
                // legacy NULL-inline rows).
                const row = db.prepare("SELECT summary_bytes FROM blocks WHERE session_id = ? AND block_id = ?").get(view.id, "b69") as { summary_bytes: Uint8Array | null };
                assert.ok(row.summary_bytes, "b69 is self-contained before the read");
                db.prepare("UPDATE blocks SET summary_bytes = ? WHERE session_id = ? AND block_id = ?").run(Buffer.from(JSON.stringify({ text: "changed original", count: 2 })), view.id, "b69");
            } else if (kind === "missing") {
                db.prepare("DELETE FROM blocks WHERE session_id = ? AND block_id = ?").run(view.id, "b69");
            } else {
                const orphans = { "b-orphan": view.blockContents.get("b-orphan"), unexpected: { one: null, full: { text: "extra original", count: 1 } } };
                db.prepare("UPDATE sessions SET orphans_json = ? WHERE session_id = ?").run(JSON.stringify(orphans), view.id);
            }
        });
        shadow.record(view);
        assert.equal(shadow.stats.verifyDrift, 1, `${kind}: ${shadow.stats.lastError}`);
        assert.equal(store.ingestWatermark(view.id), null, kind);
    }
});

test("cooperative readback compares the committed view after the live input changes", async (t) => {
    const { store, shadow, view } = fixture(t);
    view.lastMessages!.push(...Array.from({ length: 4096 }, (_, i) => message(i + 1000)));
    // The persist lane supplies a lazily hydrated content store via a Proxy.
    const contentStore = new Proxy({ version: 1 as const, byHash: {}, byRef: {} }, {});
    let readback: (() => Promise<void>) | undefined;
    shadow.record(view, undefined, contentStore, (run) => { readback = run; });
    assert.ok(readback, "the sample must use the deferred path");
    assert.ok(store.ingestWatermark(view.id), "the transaction already landed");
    assert.equal(shadow.stats.verifyOk, 0);
    view.lastMessages![70].text = "new live state";
    const messageWithMedia = view.lastMessages![69] as CoreMessage & { rawOpenaiContent: { image_url: { url: string } } };
    messageWithMedia.rawOpenaiContent.image_url.url = "changed live media";
    view.state.messageRefs.byRaw.ghost = "m00002";
    view.state.blocks[0].active = true;
    view.blockContents.get("b1")!.full.text = "changed live original";
    view.metadata.liveOnly = true;
    await readback();
    assert.equal(shadow.stats.verifyOk, 1, shadow.stats.lastError ?? "sample must pass");
    assert.equal(shadow.stats.verifyDrift, 0);
});

for (const who of ["same connection", "peer connection"] as const) {
    test(`cooperative readback discards an older verdict after a write on the ${who}`, async (t) => {
        const { store, shadow, dbPath, view } = fixture(t);
        view.lastMessages!.push(...Array.from({ length: 4096 }, (_, i) => message(i + 1000)));
        const sample = () => {
            let readback: (() => Promise<void>) | undefined;
            shadow.record(view, { lastMessages: view.lastMessages! }, undefined, (run) => { readback = run; });
            assert.ok(readback, "the save must schedule a readback");
            return readback();
        };
        const runSnapshot = store.readSnapshotAsync.bind(store);
        let changed = false;
        t.mock.method(store, "readSnapshotAsync", <T>(read: (reader: UnifiedStore) => Promise<T>) => runSnapshot(async (reader) => {
            if (!changed) {
                const before = reader.getSessionRow(view.id);
                assert.ok(before, "pin the read transaction before the competing write");
                if (who === "same connection") {
                    assert.ok(store.archiveBlock(view.id, "b69", { archiveDir: path.join(path.dirname(dbPath), "archive") }).ok);
                } else {
                    const { db } = openSqliteDatabase(dbPath);
                    try {
                        db.prepare("UPDATE sessions SET stats_json = ? WHERE session_id = ?").run('{"requests":2}', view.id);
                    } finally {
                        db.close();
                    }
                }
                assert.deepEqual(reader.getSessionRow(view.id), before);
                changed = true;
            }
            return read(reader);
        }));
        shadow.driftedSessions.add(view.id);
        shadow.driftStreaks.set(view.id, 2);
        shadow.frozenEnvelopeIds.add(view.id);
        await sample();
        assert.ok(changed, shadow.stats.lastError ?? "the competing write ran");
        assert.equal(shadow.stats.verifyOk, 0);
        assert.equal(shadow.stats.verifyDrift, 0);
        assert.equal(shadow.driftStreaks.get(view.id), 2);
        assert.equal(shadow.envelopeFrozen(view.id), true);
        assert.ok(store.ingestWatermark(view.id));

        // The next save retries the discarded sample without waiting 20 ingests.
        await sample();
        assert.equal(shadow.stats.verifyOk, 1, shadow.stats.lastError ?? "the current sample must pass");
        assert.equal(shadow.envelopeFrozen(view.id), false);
    });
}

test("missing and retired tail rows remain visible as drift", (t) => {
    for (const retired of [false, true]) {
        const { store, shadow, dbPath, view } = fixture(t);
        changeBeforeRead(t, store, dbPath, (db) => {
            const sql = retired
                ? "UPDATE messages SET retired_at = 1700000000000 WHERE session_id = ? AND msg_id = ?"
                : "DELETE FROM messages WHERE session_id = ? AND msg_id = ?";
            db.prepare(sql).run(view.id, "raw-70");
        });
        shadow.record(view);
        assert.equal(shadow.stats.verifyDrift, 1, shadow.stats.lastError ?? "missing referenced message must drift");
        assert.equal(store.ingestWatermark(view.id), null);
    }
});
