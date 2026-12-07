/**
 * #5744 (companion to issue5744-incremental-refs.test.ts): the refs ledger was
 * the dominant O(full history) leg, but the SAME full-replace shape existed on
 * two more tables maintained by ingestSession — ccr_entries (DELETE-all +
 * re-INSERT-all every save, which also destroyed and recreated every CAS blob
 * via release-to-zero) and blocks (per-block re-hash + upsert + CAS
 * bump/release dance even when the block was byte-identical). This suite pins
 * the incremental treatment of those two legs:
 *  1. statement budgets: steady-state saves touching ccr_entries / blocks cost
 *     a constant number of statements regardless of stored-set size (the old
 *     code paid ~4H and ~6B respectively);
 *  2. end-state equality: add/change/delete of ccr keys lands EXACTLY the
 *     incoming set with honest refcounts (no zero-refcount rows, deleted blobs
 *     reclaimed);
 *  3. convergence: a forced full-path save (watermark cleared) reproduces the
 *     exact same table state the diff path left behind — the "incoming set is
 *     authoritative" contract holds on both paths.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { UnifiedStore, sha256Hex } from "../src/storage/store.ts";
import { UnifiedShadow } from "../src/storage/shadow.ts";
import { planIngest, type LegacySessionLike } from "../src/storage/ingest.ts";
import type { SqliteDatabase } from "../src/storage/driver.ts";
import type { CoreMessage, CompressionBlock } from "../kernel/src/types.js";

process.env.BILI_PERSIST_ZSTD = "0";
const hermetic = fs.mkdtempSync(path.join(os.tmpdir(), "bili-5744c-hermetic-"));
process.env.BILI_CONFIG_FILE = path.join(hermetic, "no-config.json");
process.env.BILI_STORAGE_UNIFIED = "legacy";

function tmpdir(prefix: string): string {
    return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function rmBestEffort(p: string): void {
    try {
        fs.rmSync(p, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    } catch {
        /* leaked temp dir on a Windows runner is harmless */
    }
}

const refToken = (i: number): string => `m${String(i + 1).padStart(5, "0")}`;

function msg(i: number): CoreMessage {
    return { id: `h_msg${i}`, role: i % 2 === 0 ? "user" : "assistant", contentType: "text", text: `hello ${i}` } as CoreMessage;
}

const CCR_KEYS = 400;
const BLOCKS = 60;

function ccrStore(vary: number) {
    const byRef: Record<string, unknown> = {};
    for (let i = 0; i < CCR_KEYS; i++) byRef[`m${String(i).padStart(5, "0")}`] = { text: `ccr payload ${i}`, vary };
    return { version: 1 as const, byHash: {} as Record<string, string>, byRef };
}

function blockFixture(ord: number, mutate = false): CompressionBlock {
    const coveredIds = [`h_msg${ord * 2}`, `h_msg${ord * 2 + 1}`];
    return {
        blockId: `blk${ord}`,
        runId: `run${ord}`,
        summary: mutate ? `mutated summary ${ord}` : `summary body ${ord} ${"x".repeat(64)}`,
        effectiveMessageIds: coveredIds,
        directMessageIds: [],
        directBlockIds: [],
        compressedTokens: 100 + ord,
        survivedCount: 2,
        generation: "young",
        active: true,
        createdAt: 1_000 + ord,
        tier: 1,
    } as CompressionBlock;
}

/** Full-history presentation; byRaw/byRef cover exactly the presented ids. */
function mkLegacy(id: string, count: number, ccrVary: number, mutateBlock: number | null): LegacySessionLike {
    const byRaw: Record<string, string> = {};
    const byRef: Record<string, string> = {};
    const lastMessages: CoreMessage[] = [];
    for (let i = 0; i < count; i++) {
        const ref = refToken(i);
        byRaw[`h_msg${i}`] = ref;
        byRef[ref] = `h_msg${i}`;
        lastMessages.push(msg(i));
    }
    const blocks: CompressionBlock[] = [];
    const blockContents = new Map<string, { one: unknown; full: unknown }>();
    for (let ord = 0; ord < BLOCKS; ord++) {
        const b = blockFixture(ord, mutateBlock === ord);
        blocks.push(b);
        blockContents.set(`blk${ord}`, {
            one: { text: `one ${ord}`, count: 1 },
            full: { text: b.summary as string, count: 2 },
        });
    }
    return {
        id,
        createdAt: 1_000,
        lastSeen: 2_000 + count,
        meta: { protocol: "anthropic" },
        stats: { requests: count },
        metadata: {},
        state: {
            blocks,
            messageRefs: { byRaw, byRef },
            nextBlockId: BLOCKS + 1,
            nextRunId: 1,
        },
        blockContents,
        lastMessages,
        lastMessagesFolded: false,
        contentStore: ccrStore(ccrVary),
    } as LegacySessionLike;
}

interface Meters {
    ccr: () => number;
    blocks: () => number;
    blockStatements: () => readonly string[];
    reset: () => void;
    dispose: () => void;
}

function instrument(store: UnifiedStore): Meters {
    const db = (store as unknown as {
        db: { prepare(q: string): unknown } & Record<string, unknown>;
    }).db;
    const orig = (db.prepare as (q: string) => { run(...a: unknown[]): unknown; get(...a: unknown[]): unknown; all(...a: unknown[]): unknown }).bind(db);
    let ccr = 0;
    const blockStatements: string[] = [];
    db.prepare = ((q: string) => {
        const stmt = orig(q);
        const isCcr = q.includes("ccr_entries");
        const isBlocks = /\bblocks\b/.test(q);
        const record = () => {
            if (isCcr) ccr += 1;
            if (isBlocks) blockStatements.push(q);
        };
        return {
            run: (...args: unknown[]) => { record(); return stmt.run(...args); },
            get: (...args: unknown[]) => { record(); return stmt.get(...args); },
            all: (...args: unknown[]) => { record(); return stmt.all(...args); },
        };
    }) as typeof orig;
    return {
        ccr: () => ccr,
        blocks: () => blockStatements.length,
        blockStatements: () => blockStatements,
        reset: () => { ccr = 0; blockStatements.length = 0; },
        dispose: () => { db.prepare = orig; },
    };
}

function openPair(dir: string): { shadow: UnifiedShadow; store: UnifiedStore } {
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, (r) => r as LegacySessionLike);
    assert.ok(shadow, "shadow mode sidecar must open");
    return { shadow, store };
}

const SID = "sess-diff";

test("#5744: steady-state saves touch ccr_entries and blocks with a constant statement budget", (t) => {
    const dir = tmpdir("bili-5744c-budget-");
    t.after(() => rmBestEffort(dir));
    const { shadow, store } = openPair(dir);
    t.after(() => shadow.close());
    t.after(() => store.close());
    // Instrument the store the SHADOW actually writes through — openPair's
    // standalone handle is a second connection to the same file, and a meter
    // on it would read zero and make every budget below vacuous.
    const m = instrument((shadow as unknown as { sync: UnifiedStore }).sync);
    t.after(() => m.dispose());

    // Turn 0: cold full ingest — allowed to pay whatever a first ingest costs.
    shadow.record(mkLegacy(SID, 300, 0, null));
    m.reset();

    // Steady state: append 2 messages, identical ccr store and blocks.
    for (let turn = 1; turn <= 4; turn++) {
        shadow.record(mkLegacy(SID, 300 + turn * 2, 0, null));
        // One indexed read of the stored set per table; nothing else may touch
        // the table in steady state. (Old code: ccr ~4*CCR_KEYS, blocks ~6*BLOCKS.)
        // The >= 1 floors prove the meter sees the write path at all.
        assert.ok(m.ccr() >= 1 && m.ccr() <= 2, `turn ${turn}: ccr_entries touched ${m.ccr()} times, want 1..2`);
        assert.ok(m.blocks() >= 1 && m.blocks() <= 3, `turn ${turn}: blocks touched ${m.blocks()} times, want 1..3`);
        const blockReads = m.blockStatements().filter((sql) => /^\s*SELECT\b/i.test(sql));
        assert.equal(blockReads.length, 1, "steady-state ingest reads stored blocks once");
        assert.deepEqual(
            blockReads[0].match(/\bsummary_bytes\b(?: IS NOT NULL AS has_summary_bytes\b)?/gi),
            ["summary_bytes IS NOT NULL AS has_summary_bytes"],
            "ingest projects only the presence of summary bytes",
        );
        m.reset();
    }
});

test("#5744: ccr add/change/delete lands exactly the incoming set with honest refcounts", (t) => {
    const dir = tmpdir("bili-5744c-ccr-");
    t.after(() => rmBestEffort(dir));
    const { shadow, store } = openPair(dir);
    t.after(() => shadow.close());
    t.after(() => store.close());

    shadow.record(mkLegacy(SID, 100, 0, null));

    // Mutate the store: drop key idx 2, change value of idx 5, append a new key.
    const mutated = ccrStore(7);
    delete mutated.byRef[refToken(2)];
    (mutated.byRef[refToken(5)] as { text: string }).text = "changed value 5";
    mutated.byRef["mNEWKEY"] = { text: "brand new entry" };
    const legacy = mkLegacy(SID, 102, 0, null);
    legacy.contentStore = mutated;
    shadow.record(legacy);

    const rows = (store as unknown as { db: { prepare(q: string): { all(...a: unknown[]): Array<Record<string, unknown>> } } }).db
        .prepare("SELECT ord, ccr_key, content_hash FROM ccr_entries WHERE session_id = ? ORDER BY ord")
        .all(SID);
    assert.equal(rows.length, CCR_KEYS, "entry count survives the mutation (dropped one, added one)");
    for (let i = 0; i < rows.length; i++) {
        assert.equal(rows[i].ord as number, i, `ord ${i} is dense`);
    }
    const byKey = new Map(rows.map((r) => [r.ccr_key as string, r]));
    assert.equal(byKey.has(refToken(2)), false, "deleted key is gone");
    assert.equal(byKey.has("mNEWKEY"), true, "new key landed");
    const newHash = sha256Hex(JSON.stringify(mutated.byRef["mNEWKEY"]));
    assert.equal(byKey.get("mNEWKEY")?.content_hash as string, newHash, "new key holds the digest of its value");
    const changedHash = sha256Hex(JSON.stringify((mutated.byRef[refToken(5)] as object)));
    assert.equal(byKey.get(refToken(5))?.content_hash as string, changedHash, "changed key holds the NEW digest");

    // Refcount honesty: no zero/negative-refcount rows anywhere; the dropped
    // key's blob was reclaimed (delete-on-zero) since nothing else references it.
    const bad = (store as unknown as { db: { prepare(q: string): { all(): Array<Record<string, unknown>> } } }).db
        .prepare("SELECT COUNT(*) AS n FROM content WHERE refcount <= 0").all()[0];
    assert.equal(bad.n as number, 0, "no zero-refcount content rows");
    const droppedHash = sha256Hex(JSON.stringify({ text: "ccr payload 2", vary: 0 }));
    const leftover = (store as unknown as { db: { prepare(q: string): { get(...a: unknown[]): unknown } } }).db
        .prepare("SELECT 1 FROM content WHERE hash = ?").get(droppedHash);
    assert.equal(leftover, undefined, "dropped key's blob was reclaimed");
});

test("#5744: changing a block releases its old summary and backfills a legacy NULL summary", (t) => {
    const dir = tmpdir("bili-5744c-blocks-");
    t.after(() => rmBestEffort(dir));
    const { shadow, store } = openPair(dir);
    t.after(() => shadow.close());
    t.after(() => store.close());

    shadow.record(mkLegacy(SID, 100, 0, null));
    const oldSummaryJson = JSON.stringify({ text: blockFixture(3).summary as string, count: 2 });
    const oldHash = sha256Hex(oldSummaryJson);
    const db = (store as unknown as { db: { prepare(q: string): {
        get(...args: unknown[]): unknown;
        run(...args: unknown[]): { changes: number };
    } } }).db;
    assert.notEqual(db.prepare("SELECT 1 FROM content WHERE hash = ?").get(oldHash), undefined, "baseline summary blob present");

    const legacySummaryJson = JSON.stringify({ text: blockFixture(4).summary as string, count: 2 });
    const legacyHash = sha256Hex(legacySummaryJson);
    assert.equal(db.prepare("UPDATE blocks SET summary_bytes = NULL WHERE session_id = ? AND block_id = ?")
        .run(SID, "blk4").changes, 1);

    shadow.record(mkLegacy(SID, 102, 0, 3));

    assert.equal(db.prepare("SELECT 1 FROM content WHERE hash = ?").get(oldHash), undefined, "replaced summary blob released to zero");
    const legacyBlock = db.prepare(
        "SELECT CAST(b.summary_bytes AS TEXT) AS summary, b.summary_hash, c.refcount " +
        "FROM blocks b JOIN content c ON c.hash = b.summary_hash WHERE b.session_id = ? AND b.block_id = ?",
    ).get(SID, "blk4") as { summary: string | null; summary_hash: string; refcount: number };
    assert.deepEqual({ ...legacyBlock }, { summary: legacySummaryJson, summary_hash: legacyHash, refcount: 1 },
        "legacy summary is backfilled with the same CAS reference");
    const bad = db.prepare("SELECT COUNT(*) AS n FROM content WHERE refcount <= 0").get() as { n: number };
    assert.equal(bad.n, 0, "no zero-refcount content rows after the replacement");
});

test("re-stamping a block preserves both existing CAS owners without rewriting their bodies", (t) => {
    const dir = tmpdir("bili-block-owners-");
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    t.after(() => { store.close(); rmBestEffort(dir); });
    const db = Reflect.get(store, "db") as SqliteDatabase;
    const save = (tier: CompressionBlock["tier"]) => {
        const legacy = mkLegacy(SID, 100, 0, null);
        legacy.state.blocks[0]!.tier = tier;
        return store.ingestSession(planIngest(legacy), undefined, { completeLog: true });
    };
    assert.equal(save(1), true);
    const readBlock = () => db.prepare("SELECT tier, summary_hash, one_hash, summary_bytes FROM blocks WHERE session_id = ? AND block_id = ?")
        .get(SID, "blk0") as { tier: number; summary_hash: string; one_hash: string; summary_bytes: string };
    const before = readBlock();
    const readContent = () => db.prepare("SELECT hash, refcount, bytes FROM content WHERE hash IN (?, ?) ORDER BY hash")
        .all(before.summary_hash, before.one_hash);
    const originalContent = readContent();
    assert.equal(originalContent.length, 2);
    const prepare = db.prepare;
    const writes: unknown[] = [];
    db.prepare = (sql) => {
        const statement = prepare(sql);
        if (!/^\s*(?:UPDATE|DELETE FROM|INSERT INTO) content\b/i.test(sql)) return statement;
        return {
            run(...args) { writes.push(args[0]); return statement.run(...args); },
            get(...args) { writes.push(args[0]); return statement.get(...args); },
            all(...args) { writes.push(args[0]); return statement.all(...args); },
        };
    };
    try {
        assert.equal(save(2), true);
        assert.deepEqual({ ...readBlock() }, { ...before, tier: 2 });
        assert.deepEqual(readContent(), originalContent);
        assert.ok(!writes.includes(before.summary_hash) && !writes.includes(before.one_hash));
    } finally {
        db.prepare = prepare;
    }

    const setRefcount = db.prepare("UPDATE content SET refcount = ? WHERE hash = ?");
    for (const damaged of [0, -1, "bad"]) {
        assert.equal(setRefcount.run(damaged, before.summary_hash).changes, 1);
        const damagedContent = readContent();
        assert.throws(() => save(3), /invalid CAS refcount/);
        assert.equal(readBlock().tier, 2, "the failed block save rolls back");
        assert.deepEqual(readContent(), damagedContent);
    }
    assert.equal(setRefcount.run(1, before.summary_hash).changes, 1);
    assert.equal(save(3), true, "the same write can retry after the CAS row is repaired");
    assert.deepEqual({ ...readBlock() }, { ...before, tier: 3 });
    assert.deepEqual(readContent(), originalContent);
});

test("shared block CAS hashes retain one reference per owner", (t) => {
    const dir = tmpdir("bili-block-shared-owners-");
    const store = UnifiedStore.open(path.join(dir, "index.db"));
    t.after(() => { store.close(); rmBestEffort(dir); });
    const db = Reflect.get(store, "db") as SqliteDatabase;
    const ownSlot = mkLegacy("sess-shared-slot", 100, 0, null);
    const ownViews = ownSlot.blockContents.get("blk0")!;
    ownSlot.blockContents.set("blk0", { ...ownViews, one: ownViews.full });
    assert.equal(store.ingestSession(planIngest(ownSlot), undefined, { completeLog: true }), true);
    const own = db.prepare("SELECT summary_hash, one_hash FROM blocks WHERE session_id = ? AND block_id = ?")
        .get("sess-shared-slot", "blk0") as { summary_hash: string; one_hash: string };
    assert.equal(own.summary_hash, own.one_hash);
    const refs = (hash: string) => (db.prepare("SELECT refcount FROM content WHERE hash = ?").get(hash) as { refcount: number } | undefined)?.refcount;
    assert.equal(refs(own.summary_hash), 2, "the full and one slots each own the same CAS row");
    ownSlot.state.blocks[0]!.tier = 2;
    assert.equal(store.ingestSession(planIngest(ownSlot), undefined, { completeLog: true }), true);
    assert.equal(refs(own.summary_hash), 2, "re-stamping both slots preserves both owners");
    ownSlot.blockContents.set("blk0", { one: null, full: ownViews.full });
    assert.equal(store.ingestSession(planIngest(ownSlot), undefined, { completeLog: true }), true);
    assert.equal(refs(own.summary_hash), 1, "removing one slot keeps the other owner");
    ownSlot.blockContents.set("blk0", { one: null, full: { text: "replaced slot", count: 2 } });
    assert.equal(store.ingestSession(planIngest(ownSlot), undefined, { completeLog: true }), true);
    assert.equal(refs(own.summary_hash), undefined, "removing the final owner releases the CAS row");

    const crossBlock = mkLegacy("sess-shared-blocks", 100, 0, null);
    const sharedView = { text: "cross-block shared body", count: 2 };
    crossBlock.blockContents.set("blk0", { one: null, full: sharedView });
    crossBlock.blockContents.set("blk1", { one: null, full: sharedView });
    assert.equal(store.ingestSession(planIngest(crossBlock), undefined, { completeLog: true }), true);
    const shared = db.prepare("SELECT summary_hash FROM blocks WHERE session_id = ? AND block_id IN (?, ?) ORDER BY block_id")
        .all("sess-shared-blocks", "blk0", "blk1") as { summary_hash: string }[];
    assert.equal(shared.length, 2);
    assert.equal(shared[0]!.summary_hash, shared[1]!.summary_hash);
    assert.equal(refs(shared[0]!.summary_hash), 2, "each block owns the shared summary row");
    crossBlock.state.blocks[0]!.tier = 2;
    assert.equal(store.ingestSession(planIngest(crossBlock), undefined, { completeLog: true }), true);
    assert.equal(refs(shared[0]!.summary_hash), 2, "re-stamping one block preserves its shared owner's reference");
    crossBlock.blockContents.set("blk0", { one: null, full: { text: "first replacement", count: 2 } });
    assert.equal(store.ingestSession(planIngest(crossBlock), undefined, { completeLog: true }), true);
    assert.equal(refs(shared[0]!.summary_hash), 1, "replacing one block keeps the remaining owner");
    crossBlock.blockContents.set("blk1", { one: null, full: { text: "second replacement", count: 2 } });
    assert.equal(store.ingestSession(planIngest(crossBlock), undefined, { completeLog: true }), true);
    assert.equal(refs(shared[0]!.summary_hash), undefined, "replacing the last block releases the CAS row");
});

test("large block view plans keep their original bytes and detect in-place edits", () => {
    const legacy = mkLegacy(SID, 12, 0, null);
    const contents = legacy.blockContents.get("blk0")!;
    const view = { text: "\\\"折叠 🧪 ".repeat(16_384), count: 2 };
    const one = { text: "single line ".repeat(8192), count: 1 };
    legacy.blockContents.set("blk0", { ...contents, full: view, one });
    const original = JSON.stringify(view);
    const originalOne = JSON.stringify(one);

    const cold = planIngest(legacy).blocks[0]!;
    const warm = planIngest(legacy).blocks[0]!;
    view.text = `${view.text.slice(0, -1)}!`;
    one.count = 3;
    const updated = planIngest(legacy).blocks[0]!;

    for (const block of [cold, warm]) {
        assert.equal(block.summary, original);
        assert.equal(block.summaryHash, sha256Hex(original));
        assert.equal(block.one, originalOne);
        assert.equal(block.oneHash, sha256Hex(originalOne));
    }
    assert.notEqual(updated.summaryHash, warm.summaryHash);
    assert.notEqual(updated.oneHash, warm.oneHash);
    assert.equal(updated.summary, JSON.stringify(view));
    assert.equal(updated.one, JSON.stringify(one));
    assert.equal(updated.summaryHash, sha256Hex(updated.summary));
    assert.equal(updated.oneHash, sha256Hex(updated.one!));
});

test("#5744: forced full-path save converges to the exact state the diff path left behind", (t) => {
    const dir = tmpdir("bili-5744c-converge-");
    t.after(() => rmBestEffort(dir));
    const { shadow, store } = openPair(dir);
    t.after(() => shadow.close());
    t.after(() => store.close());
    const rawDb = (store as unknown as { db: { prepare(q: string): { all(...a: unknown[]): unknown[] } } }).db;

    shadow.record(mkLegacy(SID, 200, 0, null));
    shadow.record(mkLegacy(SID, 202, 0, null)); // delta turns

    const snapshot = (): string => JSON.stringify([
        rawDb.prepare("SELECT ord, raw_id, ref, ref_num FROM refs WHERE session_id = ? ORDER BY ord").all(SID),
        rawDb.prepare("SELECT ord, ccr_key, content_hash FROM ccr_entries WHERE session_id = ? ORDER BY ord").all(SID),
        rawDb.prepare("SELECT block_id, ord, start_seq, end_seq, tier, summary_hash, one_hash, active, covered_hash FROM blocks WHERE session_id = ? ORDER BY ord").all(SID),
    ]);
    const diffState = snapshot();

    // Force the next save down the full path: drop the watermark, keep the raw
    // tail (complete-log full ingest). The authoritative-set contract means the
    // three tables must come out BYTE-IDENTICAL to what the diff path wrote.
    (shadow as unknown as { sync: { clearIngestWatermark(id: string): void } }).sync.clearIngestWatermark(SID);
    shadow.record(mkLegacy(SID, 202, 0, null));
    assert.equal(snapshot(), diffState, "full-path save reproduces the diff-path end state exactly");
});

test("#5744: slow-ingest diagnostics expose WAL size and the last checkpoint triple", (t) => {
    const dir = tmpdir("bili-5744c-waldiag-");
    t.after(() => rmBestEffort(dir));
    const { shadow, store } = openPair(dir);
    t.after(() => shadow.close());
    t.after(() => store.close());

    // Exactly 20 ingests so the periodic checkpoint tick (every 20th successful
    // ingest) fires on the store the shadow writes through.
    for (let turn = 0; turn < 20; turn++) {
        shadow.record(mkLegacy(SID, 10 + turn, 0, null));
    }
    const syncStore = (shadow as unknown as { sync: UnifiedStore }).sync;
    const suffix = syncStore.walDiagnosticsSuffix();
    assert.ok(typeof suffix === "string" && suffix.length > 0, "WAL forensics available once a WAL file exists");
    assert.ok(suffix.includes("WAL"), `suffix carries the WAL size: ${suffix}`);
    assert.ok(suffix.includes("lastCheckpoint=(busy="), `last tick triple present: ${suffix}`);
    assert.ok(suffix.includes("checkpointed=") && suffix.includes("took="), `tick duration present: ${suffix}`);
});
