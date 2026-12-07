import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { BiliMessage } from "acp-kernel/wire";
import { recordAuthorityTurn } from "../src/server/egress-lane-io.ts";
import { EnvelopeRejectError, parseEnvelope } from "../src/server/envelope.ts";
import { EgressInvariantFaultError, recordEgressTurn } from "../src/storage/egress-record.ts";
import { UnifiedStore } from "../src/storage/store.ts";

const msg = (id: string, text: string, role = "user") => ({ id, role, contentType: "text", text }) as BiliMessage;
const log = () => {};

function fixture(t: TestContext) {
    const dir = mkdtempSync(join(tmpdir(), "bili-reanchor-authority-"));
    const store = UnifiedStore.open(join(dir, "index.db"));
    t.after(() => { store.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
    const sid = "authority-reanchor";
    recordEgressTurn({ store, sessionId: sid, prev: undefined, conversation: [msg("a", "alpha"), msg("b", "bravo"), msg("c", "charlie")], systemText: "SYS", nowMs: 1, armed: true });
    const snapshot = () => ({ seq: store.egressStateMaxSeq(sid), view: store.egressStateView(sid) });
    const attempt = (core: BiliMessage[], reanchor?: boolean) => {
        const { seq, view } = snapshot();
        const outcome = { base: view, baseSeq: seq, bootstrapping: false, swappedCore: core, recordCore: core };
        return recordAuthorityTurn(store, sid, outcome, "SYS", log, undefined, true, reanchor);
    };
    return { sid, snapshot, attempt };
}

test("only create permits a structural middle deletion at the authority seam", (t) => {
    const { sid, snapshot, attempt } = fixture(t);
    const before = snapshot();
    const core = [msg("a", "alpha"), msg("c", "charlie")];
    const append = parseEnvelope({ v: 1, cmd: "append", anchorId: "a", entries: [{ id: "c", msg: { role: "user", content: "charlie" } }] }, sid);
    assert.throws(() => attempt(core, append.cmd === "create"), EgressInvariantFaultError);
    assert.deepEqual(snapshot(), before);
    assert.throws(() => attempt(core), EgressInvariantFaultError);
    assert.deepEqual(snapshot(), before);
    const create = parseEnvelope({ v: 1, cmd: "create", entries: [{ id: "a", msg: { role: "user", content: "alpha" } }, { id: "c", msg: { role: "user", content: "charlie" } }] }, sid);
    assert.deepEqual(attempt(core, create.cmd === "create"), core);
    assert.ok(snapshot().seq > before.seq);
    assert.deepEqual(snapshot().view.filter((r) => r.msgid !== "egress-system").map((r) => r.msgid), ["a", "c"]);
});

test("malformed create never reaches the authority seam", (t) => {
    const { sid, snapshot } = fixture(t);
    const before = snapshot();
    for (const entries of [[], [{ id: "", msg: { role: "user", content: "bad" } }], [{ id: "a", msg: { role: "system", content: "bad" } }], [{ id: "a", msg: { role: "user", content: "one" } }, { id: "a", msg: { role: "user", content: "two" } }]]) {
        assert.throws(() => parseEnvelope({ v: 1, cmd: "create", entries }, sid), (err: unknown) => err instanceof EnvelopeRejectError && err.fault === "envelope_malformed");
    }
    assert.deepEqual(snapshot(), before);
});

test("create still rejects identity reuse and content-derived twins atomically", (t) => {
    const { snapshot, attempt } = fixture(t);
    const before = snapshot();
    for (const core of [
        [msg("a", "different identity", "assistant"), msg("c", "charlie")],
        [msg("h_0000000000000001", "alpha"), msg("c", "charlie")],
    ]) {
        assert.throws(() => attempt(core, true), (err: unknown) => err instanceof EnvelopeRejectError && err.fault === "egress_identity");
        assert.deepEqual(snapshot(), before);
    }
});
