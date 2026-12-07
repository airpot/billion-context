import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setLogCapture } from "../src/logger.ts";
import type { LegacySessionLike } from "../src/storage/ingest.ts";
import { INGEST_FAILURE_ESCALATION_STEPS, UnifiedShadow } from "../src/storage/shadow.ts";
import { recordSidecarInstance, storageStatusWire, _resetStorageRuntimeStatusForTest } from "../src/storage/runtime-status.ts";

function view(id: string): LegacySessionLike {
    return {
        id, createdAt: 1, lastSeen: 2, meta: { protocol: "anthropic" }, stats: { requests: 1 },
        metadata: {}, state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(), lastMessages: [], lastMessagesFolded: false,
    };
}
function fixture(run: (shadow: UnifiedShadow) => void): void {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-8210-"));
    const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "sqlite" }, (r) => r as LegacySessionLike);
    assert.ok(shadow);
    try { run(shadow); } finally { _resetStorageRuntimeStatusForTest(); setLogCapture(null); shadow.close(); fs.rmSync(dir, { recursive: true, force: true }); }
}

test("missing sidecar reports zero failures and no error", () => {
    _resetStorageRuntimeStatusForTest();
    const status = storageStatusWire();
    assert.equal(status.ingestFailures, 0);
    assert.equal(status.sidecarLastError, null);
});

test("ingest failures deduplicate warnings, retain latest detail and reset on success", () => {
    fixture((shadow) => {
        const lines: { level: string; message: string }[] = [];
        setLogCapture((level, message) => lines.push({ level, message }));
        recordSidecarInstance(shadow);
        const store = (shadow as unknown as { sync: { ingestSession: (...args: never[]) => boolean } }).sync;
        const original = store.ingestSession;
        let failure = "disk full";
        store.ingestSession = () => { throw new Error(failure); };
        try {
            shadow.record(view("one"));
            shadow.record(view("two"));
            assert.equal(storageStatusWire().ingestFailures, 2);
            assert.match(storageStatusWire().sidecarLastError ?? "", /disk full/);
            assert.equal(lines.filter((line) => line.level === "warn" && /failed to ingest/.test(line.message)).length, 1);
            failure = "write denied";
            shadow.record(view("three"));
            assert.equal(lines.filter((line) => line.level === "warn" && /failed to ingest/.test(line.message)).length, 2);
            assert.match(storageStatusWire().sidecarLastError ?? "", /write denied/);
        } finally { store.ingestSession = original; }
        shadow.record(view("healthy"));
        assert.equal(storageStatusWire().ingestFailures, 0);
        assert.match(storageStatusWire().sidecarLastError ?? "", /write denied/);
        assert.ok(lines.every((line) => !/JSON envelope keeps serving/.test(line.message)));
    });
});

test("a real run escalates at 100 and can escalate again after recovery", () => {
    fixture((shadow) => {
        const lines: string[] = [];
        setLogCapture((level, message) => { if (level === "error" && /CONSECUTIVE/.test(message)) lines.push(message); });
        const store = (shadow as unknown as { sync: { ingestSession: (...args: never[]) => boolean } }).sync;
        const original = store.ingestSession;
        const fail = () => { throw new Error("disk full"); };
        try {
            store.ingestSession = fail;
            for (let i = 0; i < 99; i++) shadow.record(view(`first-${i}`));
            assert.equal(shadow.ingestFailures, 99);
            assert.equal(lines.length, 0);
            shadow.record(view("first-99"));
            shadow.record(view("first-100"));
            assert.equal(shadow.ingestFailures, 101);
            assert.equal(lines.length, 1);
            store.ingestSession = original;
            shadow.record(view("recovery"));
            assert.equal(shadow.ingestFailures, 0);
            store.ingestSession = fail;
            for (let i = 0; i < 100; i++) shadow.record(view(`second-${i}`));
            assert.equal(shadow.ingestFailures, 100);
            assert.equal(lines.length, 2);
        } finally { store.ingestSession = original; }
    });
});

test("each threshold emits exactly one error, not before or after", () => {
    fixture((shadow) => {
        const lines: { level: string; message: string }[] = [];
        setLogCapture((level, message) => lines.push({ level, message }));
        const internals = shadow as unknown as { consecutiveFailures: number; noteIngestFailure: (error: unknown, phase: string) => void };
        assert.deepEqual(INGEST_FAILURE_ESCALATION_STEPS, [100, 1000, 10000, 100000]);
        for (const threshold of INGEST_FAILURE_ESCALATION_STEPS) {
            internals.consecutiveFailures = threshold - 2;
            const errorsBefore = lines.filter((line) => line.level === "error").length;
            internals.noteIngestFailure(new Error("disk full"), "ingest-session");
            assert.equal(lines.filter((line) => line.level === "error").length, errorsBefore);
            internals.noteIngestFailure(new Error("disk full"), "ingest-session");
            const errors = lines.filter((line) => line.level === "error");
            assert.equal(errors.length, errorsBefore + 1);
            assert.match(errors[errors.length - 1].message, new RegExp(`${threshold} CONSECUTIVE`));
            assert.doesNotMatch(errors[errors.length - 1].message, /JSON envelope keeps serving|NOTHING new is being durably written/);
            internals.noteIngestFailure(new Error("disk full"), "ingest-session");
            assert.equal(lines.filter((line) => line.level === "error").length, errorsBefore + 1);
        }
    });
});
