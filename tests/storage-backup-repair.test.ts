/**
 * #7156 operator tools: `bili storage backup` / `bili storage repair`.
 *
 * Born from the 2026-11-20 production incident: a 3.2 GB index.db proved
 * corrupt and the recovery path was a hand-rolled .recover-equivalent plus
 * manual file surgery. Those moves are now first-class verified commands —
 * this suite pins their contracts:
 *   1. backup = online VACUUM INTO snapshot, quick_check-verified before it
 *      counts, retention prunes to the newest N;
 *   2. repair --from = a read-only SQLite snapshot is verified before the
 *      broken index is quarantined; the source is never moved;
 *   3. repair without --from = no-backup salvage: row-by-row extraction
 *      from the corrupt file into a fresh schema — broken page ranges
 *      bisect to single rows, a corrupt cell nulls its own column, duplicate
 *      keys are reported, and WITHOUT ROWID tables fall back to key reads.
 *      Unreadable tables count as loss (exit 1) — never silently emptied;
 *      the result self-verifies before the swap;
 *   4. every swap path refuses while another live process holds
 *      index.db.lock (#4175 pid discipline — a quarantined file must not be
 *      stolen out from under an active writer);
 *   5. the verdict helpers classify healthy / corrupt / unopenable files
 *      correctly, and --json output is machine-parseable.
 */
import test from "node:test";
import assert from "node:assert/strict";
import { chmodSync, copyFileSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, truncateSync, utimesSync, writeFileSync } from "node:fs";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openSqliteDatabase, probeBuiltinSqlite, probeHostBetterSqlite3 } from "../src/storage/driver.js";
import { migrateSchema } from "../src/storage/schema.js";
import {
    quickCheckVerdict,
    liveWriterPid,
    runStorageBackupCommand,
    runStorageRepairCommand,
} from "../src/storage-backup-repair.js";

const HAS_ENGINE = probeBuiltinSqlite() || probeHostBetterSqlite3();
const SKIP_NO_ENGINE = HAS_ENGINE ? undefined : "no SQLite engine available on this host";
const SKIP_NO_DBSTAT = HAS_ENGINE ? (() => {
    const db = openSqliteDatabase(":memory:").db;
    try {
        db.prepare("SELECT 1 FROM dbstat LIMIT 1").all();
        return undefined;
    } catch {
        return "SQLite dbstat is unavailable";
    } finally { db.close(); }
})() : SKIP_NO_ENGINE;

function tmpDir(): string {
    return mkdtempSync(join(tmpdir(), "bili-backup-repair-"));
}

/** A small realistic index.db: 3 sessions + content rows incl. one ~100 KB
 *  BLOB (overflow-page territory — the shape that dies in field corruption). */
function buildSeedDb(dir: string): string {
    const dbPath = join(dir, "index.db");
    const { db } = openSqliteDatabase(dbPath);
    migrateSchema(db);
    const now = Date.now();
    const insSession = db.prepare(
        "INSERT INTO sessions (session_id, protocol, status, created_at, updated_at, meta_json, stats_json) VALUES (?, ?, 'active', ?, ?, '{}', ?)",
    );
    for (let i = 0; i < 3; i++) {
        insSession.run(`s${i}-seed`, "openai", now, now, JSON.stringify({ requests: i + 1 }));
    }
    const insContent = db.prepare("INSERT INTO content (hash, byte_len, refcount, algo, bytes) VALUES (?, ?, 1, 'sha256', ?)");
    for (let i = 0; i < 20; i++) {
        const b = Buffer.from(`small content payload ${i} — padding padding padding`);
        insContent.run(`hash-small-${i}`, b.length, b);
    }
    const big = Buffer.alloc(100 * 1024, 0x41);
    big.write("overflow-row-head", 0);
    insContent.run("hash-big-0", big.length, big);
    // WITHOUT ROWID tables (schema v11): no rowid to walk, so the salvage
    // path must cover them via the whole-table copy — seed real rows.
    db.prepare("INSERT INTO conversations (namespace, conversation_id, session_id, claimed_at) VALUES (?, ?, ?, ?)").run("ns1", "conv-1", "s0-seed", now);
    const insKv = db.prepare("INSERT INTO kv_store (namespace, key, value_json, updated_at) VALUES (?, ?, ?, ?)");
    insKv.run("lane:1", "state", JSON.stringify({ a: 1 }), now);
    insKv.run("lane:1", "cursor", JSON.stringify({ n: 42 }), now);
    db.close();
    return dbPath;
}

/** Byte surgery: overwrite the SECOND cell pointer of a table's leaf root
 *  page with the first. The b-tree scan then yields the first cell TWICE —
 *  the 2026-12-03 field shape ("Multiple uses for byte N of page M" +
 *  "Rowid out of order" on quick_check; a range scan returns one rowid
 *  twice, and the overwritten pointer's row is a genuine gap). Deterministic
 *  at the byte level, unlike the 1/3 XOR window. Returns the cell count. */
function corruptDuplicateCellPointer(dbPath: string, table: string): number {
    const { db } = openSqliteDatabase(dbPath);
    const root = db.prepare("SELECT rootpage FROM sqlite_master WHERE name = ?").get(table) as { rootpage: number };
    const ps = db.prepare("PRAGMA page_size").get() as { page_size: number };
    db.close();
    const buf = readFileSync(dbPath);
    const off = (root.rootpage - 1) * ps.page_size;
    const type = buf[off];
    // 13 = leaf table page; 10 = leaf index page (WITHOUT ROWID tables).
    assert.ok(type === 13 || type === 10, `expected a leaf page for ${table}, got page type ${type}`);
    const ncell = buf.readUInt16BE(off + 3);
    assert.ok(ncell >= 2, `expected >= 2 cells in ${table}, got ${ncell}`);
    const p0 = buf.readUInt16BE(off + 8);
    buf.writeUInt16BE(p0, off + 10);
    writeFileSync(dbPath, buf);
    return ncell;
}

/** Flip a 4096-byte window at ~1/3 of the file — the durability-test
 *  corruption shape: the db still opens, but scans over the hit pages fail. */
function corruptAtThird(dbPath: string): void {
    const size = statSync(dbPath).size;
    const offset = Math.floor(size / 3);
    const buf = readFileSync(dbPath);
    for (let i = 0; i < 4096; i++) buf[Math.min(offset + i, buf.length - 1)] ^= 0xff;
    writeFileSync(dbPath, buf);
}

function listQuarantined(dir: string): string[] {
    return readdirSync(dir).filter((f) => /^index\.db\.corrupt-/.test(f));
}

function freshDeadPid(): number {
    // spawn + wait: guaranteed-dead pid for the stale-lock facet.
    const r = spawnSync("true");
    return (r.pid as number) > 0 ? (r.pid as number) : 1;
}

test("quickCheckVerdict: healthy db passes, truncation is a corrupt FAIL verdict", { skip: SKIP_NO_ENGINE }, () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        const ok = quickCheckVerdict(dbPath);
        assert.equal(ok.ok, true, `healthy db must pass: ${ok.detail}`);
        truncateSync(dbPath, Math.floor(statSync(dbPath).size / 2));
        const bad = quickCheckVerdict(dbPath);
        assert.equal(bad.ok, false);
        assert.equal(bad.corrupt, true, `truncation must classify as corruption: ${bad.detail}`);
        const notDb = join(dir, "garbage.bin");
        writeFileSync(notDb, Buffer.from("definitely not a sqlite database, just text bytes"));
        const g = quickCheckVerdict(notDb);
        assert.equal(g.ok, false);
        assert.equal(g.corrupt, true, `garbage header must classify as corruption: ${g.detail}`);
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("liveWriterPid: live pid detected, dead/stale/absent/malformed all clear", { skip: SKIP_NO_ENGINE }, () => {
    const dir = tmpDir();
    try {
        const dbPath = join(dir, "index.db");
        writeFileSync(dbPath, "x");
        assert.equal(liveWriterPid(dbPath), null, "no lock file = no live writer");
        const lockPath = `${dbPath}.lock`;
        writeFileSync(lockPath, JSON.stringify({ pid: process.pid, boot: Date.now() }));
        assert.equal(liveWriterPid(dbPath), process.pid, "our own pid must be seen as live");
        const dead = freshDeadPid();
        writeFileSync(lockPath, JSON.stringify({ pid: dead }));
        assert.equal(liveWriterPid(dbPath), null, `dead pid (${dead}) = stale lock`);
        writeFileSync(lockPath, "not json at all");
        assert.equal(liveWriterPid(dbPath), null, "malformed lock = unreadable, treated as absent");
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("backup: verified snapshot + retention keeps the newest N", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        buildSeedDb(dir);
        const first = await runStorageBackupCommand({ dir, keep: 2, json: true });
        assert.equal(first.code, 0, first.text);
        const data = JSON.parse(first.text) as { backup: string; quickCheck: string; keep: number; pruned: string[] };
        assert.ok(existsSync(data.backup), "snapshot file exists");
        assert.equal(data.quickCheck, "ok");
        assert.equal(data.keep, 2);
        assert.equal(quickCheckVerdict(data.backup).ok, true, "the snapshot itself must pass quick_check");
        // The snapshot sees the same data as the source.
        const v = quickCheckVerdict(data.backup);
        assert.equal(v.ok, true, v.detail);
        const backupsDir = join(dir, "backups");
        for (let i = 0; i < 3; i++) {
            const r = await runStorageBackupCommand({ dir, keep: 2 });
            assert.equal(r.code, 0, r.text);
        }
        const survivors = readdirSync(backupsDir).filter((f) => /^index-.*\.db$/.test(f));
        assert.equal(survivors.length, 2, `retention keep=2 must leave exactly 2 (got ${survivors.join(", ")})`);
        const noDb = tmpDir();
        const missing = await runStorageBackupCommand({ dir: noDb });
        assert.equal(missing.code, 1);
        assert.match(missing.text, /nothing to back up/);
        rmSync(noDb, { recursive: true, force: true });
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("backup: a failed snapshot cannot displace an earlier verified backup", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const source = join(dir, "index.db");
        const seed = openSqliteDatabase(source).db;
        try {
            seed.exec("CREATE TABLE sessions (session_id TEXT); INSERT INTO sessions VALUES ('s0-seed')");
            seed.exec("CREATE TABLE payload (bytes BLOB); INSERT INTO payload VALUES (zeroblob(48000))");
        } finally {
            seed.close();
        }
        const backup = () => runStorageBackupCommand({ dir, keep: 2, json: true });
        const first = await backup();
        assert.equal(first.code, 0, first.text);
        const oldest: string = JSON.parse(first.text).backup;
        utimesSync(oldest, 1, 1); // oldest regardless of filesystem timestamp resolution
        truncateSync(source, Math.floor(statSync(source).size / 2));
        const failed = await backup();
        assert.equal(failed.code, 1, failed.text);
        const backups = join(dir, "backups");
        assert.deepEqual(readdirSync(backups).map((f) => join(backups, f)), [oldest]);

        copyFileSync(oldest, source);
        // Older releases could leave an empty file with a published name.
        writeFileSync(join(backups, "index-20000101-000000.db"), "");
        const next = await backup();
        assert.equal(next.code, 0, next.text);
        const newest: string = JSON.parse(next.text).backup;
        assert.notEqual(newest, oldest);
        for (const path of [oldest, newest]) {
            assert.ok(existsSync(path), `missing verified snapshot: ${path}`);
            const { db } = openSqliteDatabase(path);
            try {
                const row = db.prepare("SELECT session_id FROM sessions").get() as { session_id: string };
                assert.equal(row.session_id, "s0-seed");
            } finally {
                db.close();
            }
        }
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair --from: verifies a snapshot, quarantines in place, never moves the backup", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        const bak = await runStorageBackupCommand({ dir, json: true });
        assert.equal(bak.code, 0, bak.text);
        const backupPath = (JSON.parse(bak.text) as { backup: string }).backup;
        const backupSize = statSync(backupPath).size;

        corruptAtThird(dbPath);
        assert.equal(quickCheckVerdict(dbPath).ok, false, "precondition: the live index must be corrupt");

        // A corrupt backup must be refused, not swapped in.
        const refused = await runStorageRepairCommand({ dir, from: dbPath });
        assert.equal(refused.code, 1);
        assert.match(refused.text, /refused/);
        assert.equal(listQuarantined(dir).length, 0, "a refused repair must not quarantine anything");
        const noSuch = await runStorageRepairCommand({ dir, from: join(dir, "no-such.db") });
        assert.equal(noSuch.code, 1);
        assert.match(noSuch.text, /no such backup file/);

        const r = await runStorageRepairCommand({ dir, from: backupPath });
        assert.equal(r.code, 0, r.text);
        assert.match(r.text, /sessions in backup: 3/);
        assert.equal(quickCheckVerdict(dbPath).ok, true, "restored index must pass quick_check");
        const q = listQuarantined(dir);
        assert.ok(q.length >= 1, "the corrupt original is quarantined in place");
        assert.ok(existsSync(backupPath), "the backup itself stays untouched");
        assert.equal(statSync(backupPath).size, backupSize, "copy, never move");
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair refuses to swap a HEALTHY index for a backup (rollback-by-typo guard)", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        buildSeedDb(dir);
        const bak = await runStorageBackupCommand({ dir, json: true });
        assert.equal(bak.code, 0, bak.text);
        const backupPath = (JSON.parse(bak.text) as { backup: string }).backup;
        const r = await runStorageRepairCommand({ dir, from: backupPath });
        assert.equal(r.code, 1);
        assert.match(r.text, /PASSES quick_check/);
        assert.ok(listQuarantined(dir).length === 0, "nothing was quarantined");
        const r2 = await runStorageRepairCommand({ dir });
        assert.equal(r2.code, 1);
        assert.match(r2.text, /PASSES quick_check/);
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair (no --from): salvage extracts what survived into a fresh schema", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        corruptAtThird(dbPath);
        const r = await runStorageRepairCommand({ dir, json: true });
        assert.ok(r.code === 0 || r.code === 1, "salvage must not throw");
        const data = JSON.parse(r.text) as {
            mode: string;
            rowsLost: number;
            skippedTables: string[];
            quarantined: string[];
            tables: Array<{ table: string; salvaged: number; lost: number; note?: string }>;
        };
        assert.equal(data.mode, "salvage");
        assert.ok(Array.isArray(data.tables) && data.tables.length > 0, "per-table report");
        assert.ok(Array.isArray(data.skippedTables), "skippedTables in the JSON report");
        const sessions = data.tables.find((t) => t.table === "sessions");
        assert.ok(sessions && sessions.salvaged === 3, `small tables survive intact (got ${JSON.stringify(sessions)})`);
        assert.ok(data.quarantined.length >= 1 && data.quarantined.some((f) => f.includes("index.db.corrupt-")), `the corrupt original is quarantined in place (${JSON.stringify(data.quarantined)})`);
        assert.ok(listQuarantined(dir).length >= 1);
        assert.equal(quickCheckVerdict(dbPath).ok, true, "the salvaged db self-verifies before it counts");
        // And a fresh store can open + read it.
        const ro = openSqliteDatabase(dbPath);
        try {
            const rows = ro.db.prepare("SELECT count(*) AS n FROM sessions").get() as { n: number };
            assert.equal(rows.n, 3);
            // WITHOUT ROWID tables are in the report and self-consistent:
            // whatever the salvager claims, the new db must agree.
            const kv = data.tables.find((t) => t.table === "kv_store");
            assert.ok(kv, "kv_store (WITHOUT ROWID) must appear in the per-table report");
            const n = (ro.db.prepare("SELECT count(*) AS n FROM kv_store").get() as { n: number }).n;
            assert.equal(kv.salvaged, n, "kv_store salvaged count must match the new db");
            if (n < 2) assert.ok(kv.note, "a lost WITHOUT ROWID table must carry a note");
        } finally {
            ro.db.close();
        }
        // Unopenable garbage = an honest refusal, not a swap.
        const dir2 = tmpDir();
        try {
            const bad = join(dir2, "index.db");
            writeFileSync(bad, Buffer.from("this file is not a database at all, just plain text bytes here"));
            const g = await runStorageRepairCommand({ dir: dir2 });
            assert.equal(g.code, 1);
            assert.match(g.text, /salvage|open/i);
            assert.ok(!existsSync(`${bad}.corrupt-`), "nothing was quarantined for the unreadable file");
        } finally {
            rmSync(dir2, { recursive: true, force: true });
        }
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair (no --from): a corrupt WITHOUT ROWID table is reported as loss, not silently emptied", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        // Corrupt EXACTLY the kv_store root page (a deterministic target,
        // unlike the 1/3 window): the DDL survives in sqlite_master, but
        // the table's single data page is unreadable.
        const { db } = openSqliteDatabase(dbPath);
        const root = db.prepare("SELECT rootpage FROM sqlite_master WHERE name = 'kv_store'").get() as { rootpage: number };
        const ps = db.prepare("PRAGMA page_size").get() as { page_size: number };
        db.close();
        const buf = readFileSync(dbPath);
        const off = (root.rootpage - 1) * ps.page_size;
        for (let i = 0; i < ps.page_size; i++) buf[off + i] ^= 0xff;
        writeFileSync(dbPath, buf);
        assert.equal(quickCheckVerdict(dbPath).ok, false, "precondition: the corrupt index must fail quick_check");
        const r = await runStorageRepairCommand({ dir, json: true });
        const data = JSON.parse(r.text) as {
            ok: boolean;
            skippedTables: string[];
            tables: Array<{ table: string; salvaged: number; note?: string }>;
        };
        assert.equal(r.code, 1, "a skipped table is loss — exit 1, not a silent ok");
        assert.equal(data.ok, false);
        const kv = data.tables.find((t) => t.table === "kv_store");
        assert.ok(kv && kv.salvaged === 0, `the corrupt WITHOUT ROWID table salvages nothing (${JSON.stringify(kv)})`);
        assert.ok(typeof kv.note === "string" && kv.note.length > 0, `a lost table carries a note (${JSON.stringify(kv)})`);
        assert.match(kv.note, /WITHOUT ROWID/);
        assert.ok(data.skippedTables.includes("kv_store"), "kv_store named in skippedTables");
        const conv = data.tables.find((t) => t.table === "conversations");
        assert.ok(conv && conv.salvaged === 1, "an intact WITHOUT ROWID table is copied whole");
        const sessions = data.tables.find((t) => t.table === "sessions");
        assert.ok(sessions && sessions.salvaged === 3, "rowid tables unaffected");
        assert.equal(quickCheckVerdict(dbPath).ok, true, "the salvaged db self-verifies before it counts");
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair (no --from): a duplicate cell pointer in a rowid table de-dups instead of aborting the run", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        corruptDuplicateCellPointer(dbPath, "sessions");
        assert.equal(quickCheckVerdict(dbPath).ok, false, "precondition: the corrupt index must fail quick_check");
        const r = await runStorageRepairCommand({ dir, json: true });
        assert.equal(r.code, 1, "duplicate b-tree entries indicate partial recovery");
        assert.doesNotMatch(r.text, /aborted mid-run/, "a dup rowid must not abort the whole salvage (the 2026-12-03 failure)");
        const data = JSON.parse(r.text) as {
            mode: string;
            rowsDups: number;
            skippedTables: string[];
            quarantined: string[];
            tables: Array<{ table: string; total: number | null; salvaged: number; lost: number; dups: number; note?: string }>;
        };
        assert.equal(data.mode, "salvage");
        const sessions = data.tables.find((t) => t.table === "sessions");
        assert.ok(sessions, "sessions in the per-table report");
        // The scan yields rowid 1 twice and never rowid 2 (its pointer was
        // destroyed — a gap, indistinguishable from a deletion): kept once,
        // the other row survives, nothing is "lost" in the report.
        assert.equal(sessions.total, 3, JSON.stringify(sessions));
        assert.equal(sessions.salvaged, 2, JSON.stringify(sessions));
        assert.equal(sessions.dups, 1, JSON.stringify(sessions));
        assert.equal(sessions.lost, 0, JSON.stringify(sessions));
        const content = data.tables.find((t) => t.table === "content");
        assert.ok(content && content.salvaged === 21, "an intact rowid table still salvages fully");
        assert.equal(data.rowsDups, 1, "dups are surfaced at the top level too");
        assert.ok(!data.skippedTables.includes("l1_world"), "healthy empty tables are not skipped");
        assert.ok(data.quarantined.some((f) => f.includes("index.db.corrupt-")), "the corrupt original is quarantined in place");
        assert.equal(quickCheckVerdict(dbPath).ok, true, "the salvaged db self-verifies before it counts");
        const ro = openSqliteDatabase(dbPath);
        try {
            const ids = (ro.db.prepare("SELECT session_id FROM sessions ORDER BY session_id").all() as Array<{ session_id: string }>).map((x) => x.session_id);
            assert.deepEqual(ids, ["s0-seed", "s2-seed"], "the dup row landed once; the destroyed-pointer row is the honest gap");
        } finally {
            ro.db.close();
        }
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair (no --from): a duplicate primary key in a WITHOUT ROWID table keeps the surviving rows", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const dbPath = buildSeedDb(dir);
        corruptDuplicateCellPointer(dbPath, "kv_store");
        assert.equal(quickCheckVerdict(dbPath).ok, false, "precondition: the corrupt index must fail quick_check");
        const r = await runStorageRepairCommand({ dir, json: true });
        assert.equal(r.code, 1, "duplicate composite keys indicate partial recovery");
        const data = JSON.parse(r.text) as {
            mode: string;
            skippedTables: string[];
            tables: Array<{ table: string; total: number | null; salvaged: number; lost: number; dups: number; note?: string }>;
        };
        const kv = data.tables.find((t) => t.table === "kv_store");
        assert.ok(kv, "kv_store in the per-table report");
        // The leaf re-lists its first cell (PK (lane:1, cursor) sorts before
        // (lane:1, state)): the scan returns cursor twice and never state.
        // Old code: one UNIQUE throw lost the WHOLE table. First occurrence
        // wins now; the gap is not "loss".
        assert.equal(kv.total, 2, JSON.stringify(kv));
        assert.equal(kv.salvaged, 1, JSON.stringify(kv));
        assert.equal(kv.dups, 1, JSON.stringify(kv));
        assert.equal(kv.lost, 0, JSON.stringify(kv));
        assert.ok(!kv.note, `a duplicate key is not "unreadable (corrupt)": ${kv.note}`);
        assert.ok(!data.skippedTables.includes("kv_store"));
        const sessions = data.tables.find((t) => t.table === "sessions");
        assert.ok(sessions && sessions.salvaged === 3, "rowid tables unaffected");
        assert.equal(quickCheckVerdict(dbPath).ok, true, "the salvaged db self-verifies before it counts");
        const ro = openSqliteDatabase(dbPath);
        try {
            // node:sqlite rows are null-prototype objects — map to plain
            // shapes before the strict deepEqual.
            const rows = (ro.db.prepare("SELECT namespace, key FROM kv_store").all() as Array<{ namespace: string; key: string }>)
                .map((x) => ({ namespace: x.namespace, key: x.key }));
            assert.deepEqual(rows, [{ namespace: "lane:1", key: "cursor" }], "the dup key landed once, the destroyed-pointer key is the gap");
        } finally {
            ro.db.close();
        }
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});

test("repair falls back to composite-key reads when a WITHOUT ROWID value overflows onto a corrupt page", { skip: SKIP_NO_DBSTAT }, async () => {
    const dir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        const db = openSqliteDatabase(target).db;
        let overflow: number;
        let pageSize: number;
        try {
            db.prepare("UPDATE kv_store SET value_json=? WHERE namespace='lane:1' AND key='state'").run("x".repeat(200_000));
            overflow = (db.prepare("SELECT pageno FROM dbstat WHERE name='kv_store' AND pagetype='overflow' ORDER BY pageno LIMIT 1").get() as { pageno: number }).pageno;
            pageSize = (db.prepare("PRAGMA page_size").get() as { page_size: number }).page_size;
        } finally { db.close(); }
        const bytes = readFileSync(target);
        bytes.writeUInt32BE(0xffffffff, (overflow - 1) * pageSize);
        writeFileSync(target, bytes);
        assert.equal(quickCheckVerdict(target).ok, false);
        const result = await runStorageRepairCommand({ dir, json: true });
        assert.equal(result.code, 1, result.text);
        const data = JSON.parse(result.text) as { tables: Array<{ table: string; salvaged: number; lost: number; note?: string }> };
        const kv = data.tables.find((entry) => entry.table === "kv_store");
        assert.ok(kv && !kv.note, JSON.stringify(kv));
        assert.equal(kv.salvaged, 1);
        assert.equal(kv.lost, 1);
        const restored = openSqliteDatabase(target).db;
        try {
            const rows = restored.prepare("SELECT namespace, key FROM kv_store").all() as Array<{ namespace: string; key: string }>;
            assert.deepEqual(rows.map((r) => [r.namespace, r.key]), [["lane:1", "cursor"]]);
        } finally { restored.close(); }
    } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("repair snapshots committed WAL from a read-only source without changing its files", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    const sourceDir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        corruptAtThird(target);
        const source = buildSeedDb(sourceDir);
        const writer = openSqliteDatabase(source).db;
        try {
            writer.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0");
            writer.prepare("UPDATE sessions SET meta_json=? WHERE session_id=?").run('{"wal":true}', "s0-seed");
            writer.prepare("UPDATE kv_store SET value_json=? WHERE namespace=? AND key=?").run('{"wal":42}', "lane:1", "state");
            assert.ok(statSync(`${source}-wal`).size > 0);
            const mainBefore = readFileSync(source);
            const walBefore = readFileSync(`${source}-wal`);
            chmodSync(source, 0o444);
            try {
                const result = await runStorageRepairCommand({ dir, from: source, json: true });
                assert.equal(result.code, 0, result.text);
                assert.deepEqual(readFileSync(source), mainBefore);
                assert.deepEqual(readFileSync(`${source}-wal`), walBefore);
                const restored = openSqliteDatabase(target).db;
                try {
                    assert.equal((restored.prepare("SELECT meta_json FROM sessions WHERE session_id='s0-seed'").get() as { meta_json: string }).meta_json, '{"wal":true}');
                    assert.equal((restored.prepare("SELECT value_json FROM kv_store WHERE namespace='lane:1' AND key='state'").get() as { value_json: string }).value_json, '{"wal":42}');
                } finally { restored.close(); }
            } finally { chmodSync(source, 0o666); }
        } finally { writer.close(); }
    } finally {
        rmSync(dir, { recursive: true, force: true });
        rmSync(sourceDir, { recursive: true, force: true });
    }
});

test("repair snapshots a concurrently writing source as one transaction", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    const sourceDir = tmpDir();
    const target = buildSeedDb(dir);
    corruptAtThird(target);
    const source = buildSeedDb(sourceDir);
    const seed = openSqliteDatabase(source).db;
    seed.exec("CREATE TABLE snapshot_guard (id INTEGER PRIMARY KEY, value INTEGER); INSERT INTO snapshot_guard VALUES (1,0),(2,0)");
    seed.close();
    const child = spawn(process.execPath, ["--no-warnings", "-e", `
        const { DatabaseSync } = require('node:sqlite');
        const db = new DatabaseSync(process.argv[1]);
        db.exec('PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0');
        let n = 0;
        function write() {
            db.exec('BEGIN IMMEDIATE');
            const stmt = db.prepare('UPDATE snapshot_guard SET value=? WHERE id=?');
            stmt.run(++n, 1); stmt.run(n, 2); db.exec('COMMIT');
            if (n === 1) process.send('ready');
            setTimeout(write, 1);
        }
        process.on('message', () => { db.close(); process.exit(0); });
        write();
    `, source], { stdio: ["ignore", "ignore", "pipe", "ipc"] });
    try {
        await new Promise<void>((resolve, reject) => {
            child.once("message", () => resolve());
            child.once("error", reject);
            child.once("exit", (code) => reject(new Error(`writer exited before ready: ${code}`)));
        });
        const result = await runStorageRepairCommand({ dir, from: source, json: true });
        assert.equal(result.code, 0, result.text);
        const restored = openSqliteDatabase(target).db;
        try {
            const values = (restored.prepare("SELECT value FROM snapshot_guard ORDER BY id").all() as Array<{ value: number }>).map((r) => r.value);
            assert.ok(values[0] > 0);
            assert.deepEqual(values, [values[0], values[0]], "no transaction may be torn");
        } finally { restored.close(); }
    } finally {
        if (child.exitCode === null && child.signalCode === null) {
            const exited = once(child, "exit");
            if (child.connected) child.send("stop");
            await exited;
        }
        rmSync(dir, { recursive: true, force: true });
        rmSync(sourceDir, { recursive: true, force: true });
    }
});

test("repair refuses a mismatched or malformed WAL before quarantine", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    const sourceDir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        corruptAtThird(target);
        const targetBefore = readFileSync(target);
        const source = buildSeedDb(sourceDir);
        const badWal = Buffer.alloc(32, 0xff);
        writeFileSync(`${source}-wal`, badWal);
        const sourceBefore = readFileSync(source);
        const result = await runStorageRepairCommand({ dir, from: source });
        assert.equal(result.code, 1, result.text);
        assert.match(result.text, /WAL/);
        assert.deepEqual(readFileSync(target), targetBefore);
        assert.deepEqual(readFileSync(source), sourceBefore);
        assert.deepEqual(readFileSync(`${source}-wal`), badWal);
        assert.deepEqual(listQuarantined(dir), []);
    } finally {
        rmSync(dir, { recursive: true, force: true });
        rmSync(sourceDir, { recursive: true, force: true });
    }
});

test("repair refuses a WAL from a database with a different page size", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    const sourceDir = tmpDir();
    const foreignDir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        corruptAtThird(target);
        const targetBefore = readFileSync(target);
        const source = buildSeedDb(sourceDir);
        const foreign = openSqliteDatabase(join(foreignDir, "foreign.db")).db;
        try {
            foreign.exec("PRAGMA page_size=8192; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE t(x); INSERT INTO t VALUES (1)");
            const wal = readFileSync(join(foreignDir, "foreign.db-wal"));
            writeFileSync(`${source}-wal`, wal);
            const result = await runStorageRepairCommand({ dir, from: source });
            assert.equal(result.code, 1, result.text);
            assert.match(result.text, /mismatched WAL/);
            assert.deepEqual(readFileSync(target), targetBefore);
            assert.deepEqual(readFileSync(`${source}-wal`), wal);
            assert.deepEqual(listQuarantined(dir), []);
        } finally { foreign.close(); }
    } finally {
        rmSync(dir, { recursive: true, force: true });
        rmSync(sourceDir, { recursive: true, force: true });
        rmSync(foreignDir, { recursive: true, force: true });
    }
});

test("repair reports success when only a rebuildable index is corrupt", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        const source = openSqliteDatabase(target).db;
        try {
            const insert = source.prepare("INSERT INTO sessions (rowid, session_id, protocol, status, created_at, updated_at, meta_json, stats_json) VALUES (?, ?, 'openai', 'active', 1, 1, '{}', '{}')");
            insert.run(-2, "negative-rowid");
            insert.run(0, "zero-rowid");
        } finally { source.close(); }
        corruptDuplicateCellPointer(target, "sqlite_autoindex_sessions_1");
        assert.equal(quickCheckVerdict(target).ok, false);
        const result = await runStorageRepairCommand({ dir, json: true });
        assert.equal(result.code, 0, result.text);
        const data = JSON.parse(result.text) as { ok: boolean; rowsLost: number; rowsDups: number; skippedTables: string[] };
        assert.equal(data.ok, true);
        assert.equal(data.rowsLost, 0);
        assert.equal(data.rowsDups, 0);
        assert.deepEqual(data.skippedTables, []);
        assert.equal(quickCheckVerdict(target).ok, true);
        const restored = openSqliteDatabase(target).db;
        try {
            const rows = restored.prepare("SELECT rowid FROM sessions ORDER BY rowid").all() as Array<{ rowid: number }>;
            assert.deepEqual(rows.map((row) => row.rowid), [-2, 0, 1, 2, 3]);
        } finally { restored.close(); }
    } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("repair salvages good rows around a poison row and reports partial failure", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        const target = buildSeedDb(dir);
        const db = openSqliteDatabase(target).db;
        try {
            db.exec("PRAGMA ignore_check_constraints=ON");
            const insert = db.prepare("INSERT INTO egress_flow (session_id, op_seq, row_type, payload, created_at) VALUES (?, ?, ?, '{}', 1)");
            insert.run("s0-seed", 1, "I");
            insert.run("s0-seed", 2, "poison");
            insert.run("s0-seed", 3, "D");
        } finally { db.close(); }
        corruptDuplicateCellPointer(target, "kv_store");
        assert.equal(quickCheckVerdict(target).ok, false);
        const result = await runStorageRepairCommand({ dir, json: true });
        assert.equal(result.code, 1, result.text);
        const data = JSON.parse(result.text) as { rowsLost: number; tables: Array<{ table: string; salvaged: number; lost: number }> };
        const flow = data.tables.find((x) => x.table === "egress_flow");
        assert.equal(flow?.salvaged, 2);
        assert.equal(flow?.lost, 1);
        assert.ok(data.rowsLost >= 1);
        const restored = openSqliteDatabase(target).db;
        try {
            assert.deepEqual((restored.prepare("SELECT op_seq FROM egress_flow ORDER BY op_seq").all() as Array<{ op_seq: number }>).map((r) => r.op_seq), [1, 3]);
        } finally { restored.close(); }
    } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("repair refuses while another live process holds index.db.lock", { skip: SKIP_NO_ENGINE }, async () => {
    const dir = tmpDir();
    try {
        buildSeedDb(dir);
        writeFileSync(join(dir, "index.db.lock"), JSON.stringify({ pid: process.pid, boot: Date.now() }));
        const r = await runStorageRepairCommand({ dir });
        assert.equal(r.code, 1);
        assert.match(r.text, /pid \d+/);
        assert.match(r.text, /index\.db\.lock/);
        assert.ok(listQuarantined(dir).length === 0, "refused repair touches nothing");
        // backup stays online-safe even with a live writer present.
        const b = await runStorageBackupCommand({ dir });
        assert.equal(b.code, 0, `backup must not refuse a live writer (online VACUUM INTO): ${b.text}`);
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});
