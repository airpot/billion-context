# Envelope client spec (discussions/7978)

> **Status: normative, v5 (2026-11-30, owner ruling).** The single id protocol:
> one conversation, one id space, one protocol — no parallel id channels, no
> silent degrade. Server side: `docs/egress-plane.md` §envelope +
> `src/server/envelope.ts`. This page is the CONTRACT for client integrators.
>
> **v5 change (2026-11-30):** entries are **wire messages** (element-
> granular ids), not core messages. This lets the envelope carry agentic
> conversations — reasoning + tool_calls + tool-results + image parts — which
> v4's core entries could not (a wire element splits into several cores; one
> entry id must map to exactly one ledger element). Version skew is explicit:
> v4 core-shaped entries cause a hard `400 envelope_malformed`. The client
> reports the fault, forgets the ack and retries with `create`; it does not
> silently disable the envelope or switch protocols.
>
> **4-lane extension (2026-12-04, owner ruling 四个协议都接入, #8225):** the
> envelope rides ALL FOUR wire lanes (openai / anthropic / google /
> responses), not only the OpenAI lane. §2 carries the per-lane entry shapes;
> §6 carries the per-host wiring status (scan 2026-12-05).

The envelope turns "who am I / what did you already store from me" from a
per-channel best-effort into a two-command protocol: the client declares its
branch (create) or declares its anchor + the new tail (append); the server
aligns against its egress ledger, either confirms with `x-bili-ack` or hard-
refuses with `400`. After a failed turn the client forgets the ack and sends
`create` again. A malformed payload may keep failing until its cause is fixed;
the host surfaces the fault instead of silently switching protocols.

## 1. What a client must provide (two seams only)

An integration is a fill-in-the-blanks job. A host needs to supply:

1. **Branch extraction** — the conversation as **wire elements** with stable
   element ids: `[{ id, msg }]`, where
   - `id` is a stable string for that **wire element**: unchanged across
     retries of the same element, unique within the session, never re-issued.
     It is the client's own memory of "what I sent"; the server never hands
     ids out. One id per WIRE element (a `messages` entry) — NOT per kernel
     core: the server splits one wire element into several cores (reasoning /
     text / tool-call), and the ledger's derived sibling rows (`<id>#p1`,
     …) are server-owned.
   - `msg` is the element's **lane wire message** — the same bytes that
     ride the lane's conversation field at that position (openai: `messages`,
     anthropic: `messages`, google: `contents`, responses: `input`) in that
     lane's shape (openai: {role, content: string|parts, tool_calls?,
     tool_call_id?, reasoning_content?}; the other lanes per §2). The server
     canonicalizes with the kernel codec; it does not store client bytes.
   - The leading system/developer run is NOT an entry — it rides
     `x_bili_system` (see §2).
   - In the reference integration (pi) the element ids come from the lane
     walker (`laneMsgIdsForOpenAiWire` + `coreAlignEnvelopeIds` — the same
     machinery the legacy full-resend stamp uses): the proof is positional
     and all-or-nothing; if it fails, the session stays on the legacy path
     for that turn.
2. **Response hook** — associate each response with its actual outbound
   request and pass `(status, headers, requestToken)` to the SDK. Without
   request identity, do not attribute an ack to an in-flight request.

That is the whole integration. No storage, no state of the server, no
fallback logic — the SDK holds all of it.

## 2. Wire contract (host-agnostic)

**Scope: all four wire lanes** (2026-12-04 owner ruling 四个协议都接入,
#8225). Both `pluginEnvelope` and `egressPlane` default to 0 and must be
on for the envelope. A rejected stamped request does not silently fall back
to a legacy stamp. Before attachment, an unprovable host id pairing may
continue on the legacy path with a host warning. `x_bili_env` is accepted on
`/chat/completions` (openai wire), `/v1/messages` (anthropic wire), the
Google `:generateContent` / `:streamGenerateContent` lanes (contents wire)
and `/v1/responses` (Responses wire); each lane validates entries against
ITS wire (`assertLaneWireEntry`). The field is stripped from the body on
EVERY lane unconditionally (upstream never sees the bili key, even on
passthrough), and a PRESENT field with the envelope gate off is a hard
`400 envelope_malformed` drift fault on every lane — a message-less minimal
body relayed verbatim upstream would be an undiagnosable 400 from the model,
never from the proxy.

Per-lane entry shapes:

| Lane | Conversation field | Entry shape |
|---|---|---|
| openai | `messages` | v5 rules: role user/assistant/tool; content string or parts, assistant `tool_calls` |
| anthropic | `messages` | role user/assistant; content string or content-block array (tool_use / thinking ride inside content) |
| google | `contents` | role user/model; `parts` array required |
| responses | `input` | role message (user/assistant, content string/null/block-array) or type-tagged item (`function_call` needs a string `name`, `function_call_output` a string `call_id`; other typed items lenient — the element-COUNT check is the drop guard) |

System/developer content rides `x_bili_system` on EVERY lane — a
system/developer ENTRY is a malformed 400 on all four. The client extracts
it per wire: openai/responses → the leading system/developer run, the
Responses `instructions` string, the Anthropic top-level `system` text, the
Google `systemInstruction` text.

Outbound request — the **minimal body** (owner ruling 2026-11-30: envelope
sessions ship ONLY our fields — no vendor `messages`):

```jsonc
{
  "model": "…",              // kept: the upstream call needs it
  "stream": true,            // kept: generation scalars, as usual
  // …other generation scalars (temperature, top_p, …) as usual…
  "tools": [ … ],            // kept (v5): the model's capability surface —
  "tool_choice": "…",        // host state, like x_bili_system; agentic
  "parallel_tool_calls": true// turns cannot emit tool calls without it
  "x_bili_system": "…",      // optional: the leading system block (string)
  "x_bili_env": {
    "v": 1,
    "cmd": "create" | "append",
    "anchorId": "<element id, append only>",
    "entries": [
      { "id": "u1", "msg": { "role": "user", "content": "…" } },
      { "id": "a1", "msg": { "role": "assistant", "content": "…", "tool_calls": [ … ] } }
    ]
  }
}
```

- The SDK omits the vendor conversation field (`messages`, `contents`, or
  `input`). The conversation lives in `x_bili_env.entries` (create) or in
  the server's own ledger (append).
- `create`: `entries` = the full branch, in wire order. The server records
  it in the egress ledger (one element id per wire element; split elements
  get server-derived `#pN` core rows under the same element id).
- `append`: `entries` = ONLY the elements after `anchorId`. The anchor
  element's bytes stay in the server's ledger and are never re-sent.
  `anchorId` is an **id, not a re-sent row** — the server looks it up in its
  own live ledger (last occurrence — a multi-core element spans consecutive
  rows sharing the element id) and rebuilds the wire from its own rows up to
  the anchor (byte-exact; not byte-exact → `envelope_reanchor` → the client
  re-creates, which converges in one turn). The tail length must match the
  wire elements actually produced (an entry that canonicalizes to nothing is
  a `400 envelope_malformed`).
- `x_bili_system`: the leading system/developer block as plain text.
  System content is host runtime state the ledger never stores (the ledger
  is conversation rows only), so it rides its own field — never as an
  `entries` row (system entries are a malformed 400).
- Entries must use the selected lane's wire shape from the table above. A
  **core-shaped** entry in the OpenAI lane (`{text}` without `content`) is
  a `400 envelope_malformed`; version skew is explicit.

Headers:

| Direction | Header | Meaning |
|---|---|---|
| req | `x-bili-plugin: <host>` | plugin identity marker (trust boundary) |
| resp | `x-bili-ack: <seq>,<count>` | server acked the tail (seq = ledger op seq used to reject stale responses; count = branch **elements**) |
| resp | `x-bili-env-fault: <code>` | hard 400 reason |

400 codes: `envelope_reanchor` (the anchor is not in the server's live
ledger, or the whole tail already landed — it was retired by a fold, the
client restarted into a stale branch, or it never landed),
`envelope_malformed` (shape violations, gate-off drift, failed create pin,
or version skew), and `egress_identity` (identity conflict).

## 3. State machine invariants (MUST — do not reinvent)

The reference implementation is `src/agent/envelope-client.ts`
(`EnvelopeClientState`), exported from the package. A client integration
**must not** reimplement this machine; it must import it. The invariants,
for reviewers:

1. **First request, no ack yet, or the acked anchor is not in the branch →
   `create`** with the full branch. This is the ONLY recovery path *inside*
   the protocol: a create re-aligns the ledger idempotently, so every
   recoverable failure mode (reanchor 400, 5xx, network drop, fold-retired
   anchor, client restart) is healed by simply going back to create.
2. **Append only when all three hold**: the last response was
   `200` + a well-formed `x-bili-ack`; the acked id is still present in the
   branch; its index is `> 0` (an anchor at index 0 proves nothing about the
   prefix) and `< length-1` (there is a non-empty tail). Then send
   `cmd: append` with `anchorId` + the tail only.
3. **A latest-request response without 200 + a well-formed ack forgets the
   anchor.** The next request is `create`. A response from an older request
   cannot overwrite newer request state; a later observed ledger sequence
   invalidates a stale ack.
4. **A `400 envelope_malformed` remains visible.** `noteResponse` records
   the fault in `lastError`, forgets the ack and retries `create` on the next
   turn. It does not disable the session or silently switch protocols. Fix
   the payload or version mismatch if the fault repeats.
5. **Ids are memory, not proof.** The envelope is a transport, never the
   only identity. A host whose ids are unstable or missing simply keeps the
   session on the legacy path — the proxy must never silently degrade a
   stamped session (no content-hash fallback for stamped sessions).
6. **The client never echoes the server's seq.** A missing ack keeps create
   mode. Supply a unique request token at `shape` and the same token at
   `noteResponse`; when tokenless requests overlap, attribution fails closed
   and that session stays in create mode.

## 4. SDK

`EnvelopeClientState` ships in the published package
(`dist/agent/envelope-client.js`; TypeScript source at
`src/agent/envelope-client.ts`). One instance per process, shared by all
sessions (the ack table is bounded, oldest-evicted, cap 4096).

```ts
import { EnvelopeClientState } from "billion-context/envelope-client";

const env = new EnvelopeClientState(); // process-wide, once

// --- SEAM 1: branch extraction (host-specific, the only host code) ---
// entries: [{ id: <stable element id>, msg: <openai WIRE message> }] in wire
// order, leading system run excluded (it rides x_bili_system).
function myBranchEntries(): { id: string; msg: unknown }[] { /* … */ }

// --- outbound: attach before sending (the minimal body REPLACES the
// payload — the envelope owns the conversation, vendor messages go away) ---
function buildRequest(requestToken: object) {
    const entries = myBranchEntries();
    const scalars = pickScalars(basePayload); // model, stream, temperature, …
    const xBiliEnv = env.shape(mySessionId, entries, requestToken);
    if (xBiliEnv === undefined) return basePayload; // legacy path: full body
    const body: Record<string, unknown> = { ...scalars };
    for (const k of ["tools", "tool_choice", "parallel_tool_calls"])
        if (basePayload[k] !== undefined) body[k] = basePayload[k]; // capability surface
    const sys = extractSystem(basePayload);          // leading system block
    if (sys !== undefined) body["x_bili_system"] = sys;
    body["x_bili_env"] = xBiliEnv;
    return body;                                      // NO vendor `messages`
}

// --- SEAM 2: response hook (host-specific, one line) ---
function onResponse(status: number, headers: Record<string, string>, requestToken: object) {
    env.noteResponse(mySessionId, status, headers, requestToken);
}
```

Reference integrations (outbound attach + inbound ack):

- `src/agent/pi.ts` — `attachEnvelope` + `envelopeWireEntriesOf` (outbound,
  inside the pi plugin's `before_provider_request`; ids come from the lane
  walker `resolveEnvelopeIdsForFullResend`) and `noteEnvelopeResponse`
  (inbound, in the `after_provider_response` handler). That response hook
  does not identify the request, so pi does not attribute acks and remains in
  create mode. omp inherits the same wiring via `src/agent/omp-native.ts`.
- `src/agent/dsh-native.ts` — `maybeStampEnvelopeMsgIds` in the
  fetch-intercept `beforeSend` chain, AFTER the incremental divert (a
  diverted marker body never re-enters); the envelope attach runs first and
  the legacy `x-bili-msg-ids` stamp happens only when the attach bailed.
  Ack: `onResponse` uses the original request's turn id. Declared-purpose
  dispatches never attach; the server rejects an envelope that reaches a
  passthrough egress path, without forwarding its private fields.
- `src/agent/opencode-native.ts` (V1) — `opencodeV1EnvelopeBeforeSend` in
  the fetch-intercept `beforeSend`: anthropic-wire turns whose harvested ids
  align 1:1 with the wire (`alignedMsgIdsForWire`) swap to the minimal body;
  every other turn keeps the legacy stamp lane. The pre-swap body is stashed
  under a turn id so a dead-proxy direct send restores the original
  (#3304 `prepareDirectSend`).
- `src/agent/opencode-v2.ts` (V2) — `maybeAttachEnvelope` LAST in the
  `http.request` hook (after the incremental divert): the body's wire is
  detected with `detectWireFormat`, ids come from the structured
  `e.messages` (`opencodeV2MsgIdList`), and the swapped request goes out
  through `replaceRequestPayload` — all four lanes covered per mode. Ack:
  the unconditionally-registered `http.response` seam feeds
  `noteResponse` (a host without the seam keeps the create-mode degrade:
  safe, just no append savings).

## 5. Conformance

An integration is "on" when:

- `tests/envelope-client.test.ts` covers the SDK's fault, recovery and
  out-of-order response behavior;
- `tests/envelope-wire-roundtrip.test.ts` passes (the kernel codec round
  trip `openaiToCore → coreToOpenai` is a stable point for every wire shape
  the envelope carries — the byte-exact ledger contract);
- the host's branch extraction yields stable element ids (retries of the
  same element carry the same id; new elements get fresh ids; ids are never
  re-issued);
- the gate lane E (`scripts/release-gate-local.mjs --envelope`) passes for a
  scripted client speaking the same wire: create → append per turn,
  per-request ledger alignment (element ids exact, one-not-more one-not-less,
  after EVERY request), zero U ops on append, no content-hash ids ever land
  for a stamped session, server + client restart → create re-converges over
  the folded ledger, rid numbering strictly advances, state/flow twin stays
  exact.
- the **egressplane gate** verifies the EVIDENCE, not just the wire
  (owner ruling 2026-12-05: the database must record what went out).
  `scripts/gate/ledger/selftest-envelope-gate.mjs` opens the instance's
  `sessions/index.db` after each accepted leg and asserts the `egress_debug`
  row's `ids` carries `body.x_bili_env` and `resp.x-bili-ack` (plus the
  negative leg: an envelope rejected at prepare leaves NO such row); Lane P
  (`scripts/gate/plugin-lanes.mjs`, `GATE_SNAPBASE` — the envelope rides on
  by default with the plane, `GATE_ENVELOPE=0/1` to override) asserts the
  same per native agent lane, with `x-bili-plugin-conversation` present in
  the row's `inc_headers`; prefix lanes assert row presence only (their
  bodies are stamped by the proxy itself, not by an in-process host client).

## 6. Wiring status and boundaries

- **Per-host wiring status** (scan 2026-12-05, this branch):

  | Host | Status | Why |
  |---|---|---|
  | dsh | partial | fetch intercept correlates responses by turn id; the host id walker does not support Google wire |
  | pi / omp | partial, create-only | the host id walker does not support Google wire; the response hook lacks request identity, so no ack is attributed |
  | opencode V1 | wired | fetch-intercept `beforeSend`; the anthropic-wire turns whose ids align 1:1 swap to the minimal body, other turns keep the legacy `x-bili-msg-ids` lane |
  | opencode V2 | wired (id-seam build-dependent) | `http.request` hook; all four lanes via `detectWireFormat`; ack via the `http.response` seam. The host id seam itself varies by build: @opencode/cli 2.4.4 carries no ids in the event OR the wire `input`, so BOTH the envelope and the legacy stamp degrade (full resend, correct) — a build that exposes per-message ids gets full coverage without code changes |
  | hermes | follow-up | the seam EXISTS (the `llm_request` middleware receives the full provider kwargs incl. the message list, and internal messages carry stable `MESSAGE_UID`s) but the envelope client is TypeScript: wiring needs a Python port of the §3 state machine, a two-seam uid↔wire-message alignment walker (merge witnesses make one wire message composite), and its own gate lane — owner-level identity design (KDD #18), not silently skipped |
  | kimi / zcode | n/a | config-seam lanes (config.toml / provider-store rewrite) — no in-process body access, headers only; the full body reaches bili anyway and the egress ledger is built server-side |
  | claude / codex / MITM + launcher lanes | n/a | no in-process JS body seam (native binaries, or bili itself sits on the path); same server-side ledger coverage |
- **Server-side alignment**: the four `prepare-*` lanes use
  `src/server/envelope.ts` for validation, ledger alignment and ack/400
  handling. `tests/envelope-four-protocol-e2e.test.ts` exercises the lanes.
- **ZCode automatic support** is not established by this integration.
