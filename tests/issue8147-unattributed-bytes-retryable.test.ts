import test from "node:test";
import assert from "node:assert/strict";
import { unattributedByteOversizeRefusal } from "../src/agent/native-intercept.ts";

const cap = 8 * 1024 * 1024;

for (const url of ["https://api.example.com/v1/chat/completions", "https://api.anthropic.com/v1/messages"]) {
    for (const [label, mediaBytes, retryable] of [
        ["over the ceiling", cap + 1, false],
        ["at the ceiling", cap, false],
        ["below the ceiling", cap - 1, true],
        ["absent", undefined, true],
    ] as const) {
        test(`#8147: ${url.endsWith("/messages") ? "anthropic" : "openai"} media ${label}`, async () => {
            const response = unattributedByteOversizeRefusal(url, { bytes: cap + 1024, cap, mediaBytes });
            assert.equal(response.status, 422);
            assert.equal(response.headers.get("x-bili-gate"), "oversize-refusal-unattributed-bytes");
            const body = await response.json() as { error: { type: string; code?: string; message: string; retryable: boolean } };
            assert.equal(body.error.retryable, retryable);
            assert.equal(body.error.type, url.endsWith("/messages") ? "invalid_request_error" : "server_error");
            if (!url.endsWith("/messages")) assert.equal(body.error.code, "bili_gate_oversize_refusal_unattributed_bytes");
            if (!retryable) assert.match(body.error.message, /media alone already exceeds the ceiling/);
        });
    }
}
