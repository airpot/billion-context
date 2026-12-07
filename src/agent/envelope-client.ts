// Plugin envelope (discussions/7978) — the CLIENT side of the single id
// protocol, extracted from the pi extension (src/agent/pi.ts) into its own
// module so the state machine is unit-testable (the pi extension itself is
// only reachable through a live pi process).
//
// The client ships its wire elements (one entry per non-system wire
// element; ids proven by the lane walker in pi.ts) in the body under
// `x_bili_env`; the server re-canonicalizes, aligns against the egress
// ledger and acks the tail in `x-bili-ack` ("<op_seq>,<element count>").
//
// Failed turns clear the ack and retry with create. Malformed payloads are
// reported to the host; they never silently switch to the legacy protocol.

export interface EnvEntry {
    id: string;
    msg: unknown;
}

export interface EnvPayload {
    v: 1;
    cmd: "create" | "append";
    /** append only — the id of the last entry the server last ACKED (the
     *  anchor is an id, not a re-sent row: the server looks it up in its
     *  own live ledger — owner ruling 2026-11-30). */
    anchorId?: string;
    /** create: the full branch. append: ONLY the entries after the anchor
     *  (the anchor row's bytes stay in the server's ledger, never re-sent). */
    entries: EnvEntry[];
}

export type EnvelopeRequestToken = object | string;

export class EnvelopeClientState {
    private acks = new Map<string, { seq: number; lastId: string }>();
    private pending = new Map<string, Map<EnvelopeRequestToken | undefined, { order: number; lastId: string }>>();
    private latest = new Map<string, number>();
    private seenSeq = new Map<string, number>();
    private legacyBlocked = new Set<string>();
    private legacyBlockedAll = false;
    private order = 0;
    lastError = "";

    constructor(private ackCap = 4096) {}

    private trim<T>(map: Map<string, T>): void {
        if (map.size > this.ackCap) {
            const oldest = map.keys().next().value;
            if (oldest !== undefined) map.delete(oldest);
        }
    }

    private blockLegacy(sid: string): void {
        this.acks.delete(sid);
        this.legacyBlocked.add(sid);
        if (this.legacyBlocked.size > this.ackCap) {
            this.legacyBlockedAll = true;
            this.legacyBlocked.clear();
        }
    }

    private remember(sid: string, lastId: string, token: EnvelopeRequestToken | undefined): void {
        const order = ++this.order;
        this.latest.set(sid, order);
        this.trim(this.latest);
        let pending = this.pending.get(sid);
        if (pending === undefined) {
            pending = new Map();
            this.pending.set(sid, pending);
            if (this.pending.size > this.ackCap) {
                const oldest = this.pending.entries().next();
                if (!oldest.done) {
                    if (oldest.value[1].has(undefined)) this.blockLegacy(oldest.value[0]);
                    this.pending.delete(oldest.value[0]);
                }
            }
        }
        if ((token === undefined && (pending.size > 0 || this.legacyBlockedAll || this.legacyBlocked.has(sid))) || pending.has(token)) {
            this.blockLegacy(sid);
            pending.delete(undefined);
            return;
        }
        pending.set(token, { order, lastId });
        if (pending.size > this.ackCap) {
            const oldest = pending.keys().next();
            if (!oldest.done) pending.delete(oldest.value);
        }
    }

    /** The `x_bili_env` body field for the OUTBOUND request of `sid`, or
     *  undefined when there is nothing to send (no entries).
     *
     * append when the last-acked id is still in the branch and is NOT the
     * last entry (anchorId + only the newer entries); create otherwise
     * (fresh session, branch shrank — compaction/fork — no ack yet, or the
     * acked id vanished from the branch). */
    shape(sid: string, entries: EnvEntry[], token?: EnvelopeRequestToken): EnvPayload | undefined {
        if (!sid || entries.length === 0) return undefined;
        const pending = this.pending.get(sid);
        const ambiguous = token === undefined && ((pending?.size ?? 0) > 0 || this.legacyBlockedAll || this.legacyBlocked.has(sid));
        const ack = ambiguous ? undefined : this.acks.get(sid);
        const at = ack !== undefined ? entries.findIndex((e) => e.id === ack.lastId) : -1;
        this.remember(sid, entries[entries.length - 1].id, token);
        if (ack !== undefined && at > 0 && at < entries.length - 1) {
            return { v: 1, cmd: "append", anchorId: ack.lastId, entries: entries.slice(at + 1) };
        }
        return { v: 1, cmd: "create", entries };
    }

    /** A token must identify the actual request when turns overlap. Without
     *  one, an overlapping session stays in create mode rather than guessing. */
    noteResponse(sid: string, status: unknown, headers: Record<string, unknown> | undefined, token?: EnvelopeRequestToken): boolean {
        if (token === undefined && (this.legacyBlockedAll || this.legacyBlocked.has(sid))) return false;
        const pending = this.pending.get(sid);
        const sent = pending?.get(token);
        if (sent === undefined) return false;
        pending?.delete(token);
        if (pending?.size === 0) this.pending.delete(sid);
        const ack = headers?.["x-bili-ack"];
        const seq = typeof ack === "string" && /^\d+,\d+$/.test(ack) ? Number(ack.split(",")[0]) : 0;
        const previousSeq = this.seenSeq.get(sid) ?? 0;
        if (status === 200 && Number.isSafeInteger(seq) && seq > previousSeq) {
            this.seenSeq.set(sid, seq);
            this.trim(this.seenSeq);
        }
        if (sent.order !== this.latest.get(sid)) {
            const current = this.acks.get(sid);
            if (status === 200 && Number.isSafeInteger(seq) && current !== undefined && seq > current.seq) this.acks.delete(sid);
            return false;
        }
        if (status !== 200) {
            const fault = typeof headers?.["x-bili-env-fault"] === "string" ? headers["x-bili-env-fault"] : "";
            this.lastError = `status=${String(status)}${fault ? ` fault=${fault}` : ""}`;
            this.acks.delete(sid);
            return true;
        }
        if (!Number.isSafeInteger(seq) || seq <= 0 || seq < previousSeq) { this.acks.delete(sid); this.lastError = ""; return true; }
        this.acks.set(sid, { seq, lastId: sent.lastId });
        this.lastError = "";
        this.trim(this.acks);
        return true;
    }
}
