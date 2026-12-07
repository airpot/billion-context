import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { createInitialState, type CoreMessage } from "acp-kernel";
import type { SqliteDatabase } from "../src/storage/driver.ts";
import { loadLegacyView, planIngest } from "../src/storage/ingest.ts";
import { UnifiedStore } from "../src/storage/store.ts";
import { rmrf } from "./tmp-rm.ts";

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-duplicate-ingest-"));
    const store = UnifiedStore.open(join(dir, "index.db"));
    t.after(() => {
        store.close();
        rmrf(dir);
    });
    const db = Reflect.get(store, "db") as SqliteDatabase;
    const id = "duplicate-ingest";
    const messages: CoreMessage[] = ["first", "before", "last"].map((text, index) => ({
        id: `message-${index}`, role: "user", contentType: "text", text, ts: 1_700_000_000_000 + index,
    }));
    const save = (lastMessages: CoreMessage[] = messages) => store.ingestSession(planIngest({
        id, createdAt: 1_700_000_000_000, lastSeen: 1_700_000_000_003,
        meta: { protocol: "openai" }, stats: {}, metadata: {}, state: { ...createInitialState() },
        blockContents: new Map(), lastMessages, lastMessagesFolded: false,
    }), undefined, { completeLog: true });
    const snapshot = () => ({
        session: store.getSessionRow(id),
        messages: store.getMessages(id, { includeRetired: true }),
        content: db.prepare("SELECT hash, refcount, bytes FROM content ORDER BY hash").all(),
        media: db.prepare("SELECT seq, media_hash FROM message_media WHERE session_id = ? ORDER BY seq, media_hash").all(id),
    });
    return { store, db, id, messages, save, snapshot };
}

// Refcount increments followed by decrements leave the same rows but still
// write to SQLite. Count the statements as well as comparing the result.
test("full ingest: an exact resend skips message and content writes", (t) => {
    const { db, save, snapshot } = fixture(t);
    const prepare = db.prepare.bind(db);
    let writes = 0;
    db.prepare = (sql) => {
        const statement = prepare(sql);
        const isMessageOrContentWrite = /^\s*(?:INSERT (?:OR IGNORE )?INTO|UPDATE|DELETE FROM)\s+(?:content|messages)\b/i.test(sql);
        if (!isMessageOrContentWrite) return statement;
        return {
            run(...args) { writes++; return statement.run(...args); },
            get(...args) { writes++; return statement.get(...args); },
            all(...args) { writes++; return statement.all(...args); },
        };
    };
    try {
        assert.equal(save(), true);
        assert.ok(writes > 0, "the meter observes the initial inserts");
        const before = snapshot();
        writes = 0;
        assert.equal(save(), true);
        assert.equal(writes, 0);
        assert.deepEqual(snapshot(), before);
    } finally {
        db.prepare = prepare;
    }
});

test("full ingest: an equal-length middle edit is persisted and the old message can return", (t) => {
    const { store, id, messages, save } = fixture(t);
    const [first, middle, last] = messages;
    assert.equal(save(), true);
    const before = store.getMessages(id);
    const replacement = "edited";
    assert.equal(Buffer.byteLength(replacement), Buffer.byteLength(middle!.text!));
    assert.equal(save([first!, { ...middle!, text: replacement }, last!]), true);
    const rows = store.getMessages(id, { includeRetired: true });
    assert.equal(rows.length, 4);
    assert.equal(rows.find((row) => row.seq === before[0]!.seq)?.retiredAt, null);
    assert.equal(rows.find((row) => row.seq === before[2]!.seq)?.retiredAt, null);
    assert.notEqual(rows.find((row) => row.seq === before[1]!.seq)?.retiredAt, null);
    const readTail = () => loadLegacyView({
        session: store.getSessionRow(id)!, messages: store.getMessages(id),
        blocks: store.getBlocks(id), deadRefs: store.getDeadRefs(id), refs: store.getRefs(id),
    }).lastMessages?.map((message) => message.text);
    assert.deepEqual(readTail(), ["first", "edited", "last"]);
    assert.equal(save(), true);
    assert.deepEqual(readTail(), ["first", "before", "last"]);
    assert.deepEqual(store.getMessages(id).map((row) => row.seq), before.map((row) => row.seq));
});

// Adapted from upstream #6850 (2e35732fdcd5). A broken CAS entry must still
// reach the normal write path, including its transaction rollback.
for (const corruption of ["missing CAS row", "zero CAS refcount", "nonnumeric CAS refcount"] as const) {
    test(`full ingest: ${corruption} still fails and rolls back`, (t) => {
        const { db, id, messages, save } = fixture(t);
        const one = messages.slice(0, 1);
        assert.equal(save(one), true);
        const row = db.prepare("SELECT content_hash FROM messages WHERE session_id = ?").get(id) as { content_hash: string };
        if (corruption === "missing CAS row") {
            db.exec("PRAGMA foreign_keys = OFF");
            assert.equal(db.prepare("DELETE FROM content WHERE hash = ?").run(row.content_hash).changes, 1);
            db.exec("PRAGMA foreign_keys = ON");
            assert.equal(db.prepare("PRAGMA foreign_key_check").all().length, 1);
        } else {
            const badRefcount = corruption === "zero CAS refcount" ? 0 : "bad";
            assert.equal(db.prepare("UPDATE content SET refcount = ? WHERE hash = ?").run(badRefcount, row.content_hash).changes, 1);
        }
        const durableRows = () => [
            db.prepare("SELECT * FROM sessions WHERE session_id = ?").get(id),
            db.prepare("SELECT * FROM messages WHERE session_id = ? ORDER BY seq").all(id),
            db.prepare("SELECT * FROM content ORDER BY hash").all(),
        ];
        const before = durableRows();
        assert.throws(() => save(one), /FOREIGN KEY constraint failed/);
        assert.deepEqual(durableRows(), before);
    });
}
