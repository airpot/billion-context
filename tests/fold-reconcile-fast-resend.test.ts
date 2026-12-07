// Clean-resend fast path of `reconcileFoldCoverage`.
//
// The steady state of a long session is a verbatim resend of the previous
// history plus the newest turn. The general claim ladder still walks the whole
// wire on such a pass (positional align + resync runs + content passes), which
// measured 3.2 s of a 7.5 s local turn at 78k resent messages, while nothing
// can drift. The fast path proves that from three facts — an exact
// tail-anchored run of the stored order backbone, an unchanged set of covered
// ids absent from the wire, and a clean previous pass — and then only rolls
// the backbone forward.
//
// These tests pin the gate: a clean extension takes the resend path and
// fingerprints ONLY the appended tail, and every shape the path cannot prove
// (mutated window, changed absent set, dirty previous pass, oversized tail,
// rewritten shorter wire) falls back to the ladder instead of being mistaken
// for a clean resend.
import { test, describe } from "node:test";
import assert from "node:assert/strict";
import {
    normalizedIdentity,
    positionalFingerprint,
    positionalFingerprintWorkCount,
    reconcileFoldCoverage,
    reconcileFoldCoverageAsync,
    resetPositionalFingerprintWork,
    type FoldAnchor,
} from "../src/fold-reconcile.ts";
import type { CoreMessage } from "acp-kernel";
import { responsesToCore } from "acp-kernel/wire";
import { applyMsgIdPin } from "../src/msgid-pin.ts";
import type { Session } from "../src/session.ts";

function msg(id: string, role: string, text: string): CoreMessage {
    return { id, role, contentType: "text", text } as CoreMessage;
}

function wire(prefix: string, count: number): CoreMessage[] {
    const out: CoreMessage[] = [];
    for (let i = 0; i < count; i++) {
        out.push(msg(`${prefix}${i}`, i % 2 === 0 ? "user" : "assistant", `${prefix} text ${i}`));
    }
    return out;
}

function sessionWithFold(coveredIds: string[]): Session {
    return {
        id: "s1",
        state: {
            blocks: [{
                active: true,
                blockId: "b1",
                effectiveMessageIds: [...coveredIds],
                directMessageIds: [...coveredIds],
            }],
        },
        metadata: {},
    } as unknown as Session;
}

/** A session whose stored order and positions describe the previous wire. */
function sessionOf(opts: {
    order: CoreMessage[];
    coveredIds: string[];
    absent?: string[];
    clean?: boolean;
}): Session {
    const ids = opts.order.map((m) => m.id as string);
    const session = sessionWithFold(opts.coveredIds);
    Object.assign(session.metadata, {
        foldAnchorOrder: ids,
        foldPositions: { ids, canon: opts.order.map((m) => positionalFingerprint(m)) },
        foldAnchors: {},
        foldAbsentCovered: opts.absent ?? [],
        foldCleanPass: opts.clean ?? true,
    });
    return session;
}

const opts = () => ({ mode: "repair" as const, sessionId: "s1", log: () => {} });

function seedCleanPass(previous: CoreMessage[], coveredIds: string[]): Session {
    const session = sessionWithFold(coveredIds);
    const result = reconcileFoldCoverage(session, previous, opts());
    assert.equal(result.kind, "resend");
    assert.ok(session.metadata.foldCoverageByBlock);
    assert.equal(session.metadata.foldCleanPass, true);
    assert.equal(Object.hasOwn(session.metadata, "foldAbsentCovered"), false);
    session.metadata = JSON.parse(JSON.stringify(session.metadata));
    return session;
}

/** Fingerprints computed by one pass: the fast path hashes only the appended
 *  tail, the ladder hashes (at least) the whole alignment window. */
function fingerprintWork(run: () => void): number {
    resetPositionalFingerprintWork();
    run();
    return positionalFingerprintWorkCount();
}

test("cooperative first reconciliation services I/O and matches the synchronous fold state", async () => {
    const previous = wire("history-", 4096).map((message) => ({
        ...message, text: `${message.text} ${"output of a local build result ".repeat(48)}`,
    }));
    const covered = previous.slice(0, 3584).map((message) => message.id!);
    const syncSession = sessionWithFold(covered);
    const asyncSession = sessionWithFold(covered);
    const pending = { [covered[0]!]: 1 };
    syncSession.metadata.foldOffloadPending = { ...pending };
    asyncSession.metadata.foldOffloadPending = { ...pending };
    const sync = reconcileFoldCoverage(syncSession, previous, opts());
    let completed = false;
    let observations = 0;
    let sawPartialMemo = false;
    const observe = () => {
        if (completed) return;
        observations++;
        const current = asyncSession.metadata.foldOffloadPending as typeof pending | undefined;
        sawPartialMemo ||= current?.[covered[0]!] !== 1;
        setImmediate(observe);
    };
    setImmediate(observe);
    let actual;
    try {
        actual = await reconcileFoldCoverageAsync(asyncSession, previous, opts);
    } finally {
        completed = true;
    }
    assert.ok(observations > 1, "the long first-pass scan must let queued I/O run between batches");
    assert.equal(sawPartialMemo, false, "a save between batches still sees the previous fold memo");
    assert.equal(asyncSession.metadata.foldOffloadPending, undefined);
    assert.deepEqual(actual, sync);
    assert.deepEqual(asyncSession.metadata, syncSession.metadata);
    assert.deepEqual(asyncSession.state, syncSession.state);
});

test("cooperative reconciliation restarts when a save replaces the session state", async (t) => {
    const messages = wire("history-", 64);
    const session = sessionWithFold([messages[0]!.id!]);
    const newer = sessionWithFold([messages[1]!.id!]);
    const expected = sessionWithFold([messages[1]!.id!]);
    const result = reconcileFoldCoverage(expected, messages, opts());
    let now = 0;
    t.mock.method(performance, "now", () => { now += 21; return now; });
    setImmediate(() => { session.state = newer.state; });

    const lookedUp: string[] = [];
    const committed: string[] = [];
    const actual = await reconcileFoldCoverageAsync(session, messages, () => {
        const coveredId = session.state.blocks[0]!.effectiveMessageIds[0]!;
        lookedUp.push(coveredId);
        return { ...opts(), commitStoredLookup: () => { committed.push(coveredId); } };
    });
    assert.deepEqual(lookedUp, [messages[0]!.id, messages[1]!.id]);
    assert.deepEqual(committed, [messages[1]!.id]);
    assert.deepEqual(actual, result);
    assert.deepEqual(session.state, expected.state);
    assert.deepEqual(session.metadata, expected.metadata);
});

describe("fold-reconcile clean-resend fast path", () => {
    test("a resend preserves wire order and uses the last occurrence of duplicate tail ids", () => {
        const previous = wire("m", 12);
        const covered = ["m0", "m1", "m4"];
        const session = sessionOf({ order: previous, coveredIds: covered });
        const first = msg("n0", "user", "first");
        const middle = msg("n1", "assistant", "middle");
        const last = msg("n0", "user", "last");
        // Exercise the defensive path for a wire message without an id.
        const idless = { role: "user", contentType: "text", text: "no id" } as CoreMessage;
        const extended = [...previous, first, idless, middle, last];

        let result!: ReturnType<typeof reconcileFoldCoverage>;
        const work = fingerprintWork(() => { result = reconcileFoldCoverage(session, extended, opts()); });

        assert.equal(result.kind, "resend");
        assert.equal(work, 3, "the fast path fingerprints only the appended ids");
        assert.equal(session.metadata.foldCoverageByBlock, undefined, "the fast path records no coverage evidence");
        const positions = session.metadata.foldPositions as { ids: string[]; canon: string[] };
        assert.deepEqual(positions.ids, [...previous.slice(3).map((m) => m.id), "n0", "n1", "n0"]);
        assert.equal(positions.canon.length, positions.ids.length);
        const lastFingerprint = positionalFingerprint(last);
        assert.deepEqual(positions.canon.slice(-3), [lastFingerprint, positionalFingerprint(middle), lastFingerprint]);
        assert.deepEqual(session.metadata.foldAnchorOrder, positions.ids);
        assert.deepEqual(
            (session.state.blocks as { effectiveMessageIds: string[] }[])[0]!.effectiveMessageIds,
            covered,
            "the fast path must not touch coverage",
        );
    });

    test("an actual clean pass with no absent ids still uses full reconciliation on append", () => {
        const previous = wire("m", 12);
        const session = seedCleanPass(previous, ["m0", "m1"]);
        const priorCoverage = session.metadata.foldCoverageByBlock;
        const extended = [...previous, ...wire("n", 2)];

        assert.equal(reconcileFoldCoverage(session, extended, opts()).kind, "resend");
        assert.notStrictEqual(session.metadata.foldCoverageByBlock, priorCoverage, "the full pass refreshed coverage");
        assert.deepEqual(session.metadata.foldAnchorOrder, extended.map((m) => m.id));
    });

    test("a host-pinned id can keep its slot across a content edit", () => {
        const messages = wire("m", 12);
        const hostIds = messages.map((_, i) => `host-${i}`);
        const previous = applyMsgIdPin(messages, hostIds);
        const session = seedCleanPass(previous, [hostIds[0]!]);
        const priorCoverage = session.metadata.foldCoverageByBlock;
        const anchor = (session.metadata.foldAnchors as Record<string, FoldAnchor>)[hostIds[0]!]!;
        const extended = applyMsgIdPin(
            [{ ...messages[0]!, text: "m edit 0" }, ...messages.slice(1), ...wire("n", 1)],
            [...hostIds, "host-tail"],
        );

        assert.deepEqual(extended.slice(0, previous.length).map((m) => m.id), hostIds);
        assert.equal(extended[0]!.text?.length, anchor.b);
        assert.notEqual(normalizedIdentity(extended[0]!), anchor.n);
        reconcileFoldCoverage(session, extended, opts());
        assert.notStrictEqual(session.metadata.foldCoverageByBlock, priorCoverage, "the edit still goes through the full pass");
        assert.deepEqual(session.metadata.foldAnchorOrder, [...hostIds, "host-tail"]);
    });

    test("the full pass detects a Responses call_id rewrite under the same derived ids", () => {
        const pair = (callId: string) => responsesToCore({ input: [
            { type: "function_call", call_id: callId, name: "lookup", arguments: "{}" },
            { type: "function_call_output", call_id: callId, output: "result" },
        ] }).msgs;
        const oldPair = pair("call_before");
        const newPair = pair("call_after");
        const history = wire("m", 12);
        const covered = oldPair.map((m) => m.id!);
        const session = seedCleanPass([...history.slice(0, 4), ...oldPair, ...history.slice(4)], covered);
        const extended = [...history.slice(0, 4), ...newPair, ...history.slice(4), ...wire("n", 1)];

        assert.deepEqual(newPair.map((m) => m.id), covered);
        assert.deepEqual(newPair.map(positionalFingerprint), oldPair.map(positionalFingerprint));
        const result = reconcileFoldCoverage(session, extended, opts());
        assert.equal(result.kind, "unmatched");
        assert.equal(result.unmatched, 2);
    });

    test("an id that changes inside the window falls back to the claim ladder", () => {
        const previous = wire("m", 12);
        const session = sessionOf({ order: previous, coveredIds: ["m0", "m1", "m5"] });
        const rewritten = [...previous];
        // Same bytes under a new id: only the general ladder can prove the
        // covered core moved to the new slot.
        rewritten[5] = msg("x5", "assistant", previous[5]!.text as string);
        rewritten.push(...wire("n", 2));

        let result!: ReturnType<typeof reconcileFoldCoverage>;
        fingerprintWork(() => { result = reconcileFoldCoverage(session, rewritten, opts()); });

        assert.equal(result.kind, "reanchored");
        assert.equal(result.claims, 1);
        assert.notEqual(session.metadata.foldCoverageByBlock, undefined, "the ladder persisted coverage evidence");
    });

    test("a changed absent-set falls back to the claim ladder", () => {
        const previous = wire("m", 12);
        const session = sessionOf({ order: previous, coveredIds: ["m0", "m1", "gone"], absent: [] });

        let result!: ReturnType<typeof reconcileFoldCoverage>;
        fingerprintWork(() => { result = reconcileFoldCoverage(session, [...previous, ...wire("n", 2)], opts()); });

        assert.notEqual(result.kind, "resend", "a newly absent covered id must not read as a clean resend");
        assert.notEqual(session.metadata.foldCoverageByBlock, undefined, "the ladder persisted coverage evidence");
        assert.deepEqual(session.metadata.foldAbsentCovered, ["gone"]);
    });

    test("a dirty previous pass falls back to the claim ladder", () => {
        const previous = wire("m", 12);
        const session = sessionOf({ order: previous, coveredIds: ["m0", "m1"], clean: false });

        fingerprintWork(() => {
            reconcileFoldCoverage(session, [...previous, ...wire("n", 2)], opts());
        });

        assert.notEqual(session.metadata.foldCoverageByBlock, undefined,
            "a pass with claims/reaps must be re-judged by the ladder, not trusted as a resend");
    });

    test("an oversized appended tail falls back to the claim ladder", () => {
        const previous = wire("m", 12);
        const session = sessionOf({ order: previous, coveredIds: ["m0", "m1"] });
        const extended = [...previous, ...wire("n", 600)];

        let result!: ReturnType<typeof reconcileFoldCoverage>;
        fingerprintWork(() => { result = reconcileFoldCoverage(session, extended, opts()); });

        assert.equal(result.kind, "resend");
        assert.notEqual(session.metadata.foldCoverageByBlock, undefined,
            "beyond the delta cap the ladder, not the fast path, judges the wire");
        const positions = session.metadata.foldPositions as { ids: string[] };
        assert.equal(positions.ids.length, Math.min(extended.length, 32768));
    });

    test("a rewritten shorter wire never takes the fast path", () => {
        const previous = wire("m", 12);
        const session = sessionOf({ order: previous, coveredIds: ["m0", "m1"] });

        let result!: ReturnType<typeof reconcileFoldCoverage>;
        fingerprintWork(() => { result = reconcileFoldCoverage(session, previous.slice(0, 8), opts()); });

        assert.notEqual(result.kind, "resend", "compaction is not an extension");
        assert.equal(session.metadata.foldCoverageByBlock, undefined);
    });
});
