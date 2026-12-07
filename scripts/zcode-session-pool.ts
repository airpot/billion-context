import { randomUUID } from "node:crypto";
import { readFile, realpath, rename, unlink, writeFile } from "node:fs/promises";
import { createServer, request, type IncomingHttpHeaders, type IncomingMessage, type ServerResponse } from "node:http";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { StringDecoder } from "node:string_decoder";
import { clientConversationHeader } from "../src/session-headers.js";
import { createSseFramer, sseEventData } from "../src/sse-util.js";

const loopback = "127.0.0.1";
const MiB = 1024 ** 2;
const healthPath = "/__bili/health";
const manifestPath = "/__bili/plugin/manifest";
const statusPath = "/__bili/plugin/status";
const registerPath = "/__bili/plugin/register";
const toolPath = "/__bili/plugin/tool";
const managementLimit = MiB;
const lightPreparingLimit = 4;
const lightStreamStartGraceMs = 1_000;

interface Config {
    port: number;
    shards: Array<{ id: string; port: number }>;
    routesFile: string;
    heavyBytes?: number;
    maxQueued?: number;
    maxQueuedBytes?: number;
    queueTimeoutMs?: number;
}

type AdmissionReason = "small-body" | "large-body" | "encoded-body" | "unknown-length";

interface Pending {
    session: string;
    reason: AdmissionReason;
    heavy: boolean;
    bytes: number;
    enqueuedAt: number;
    req: IncomingMessage;
    res: ServerResponse;
    timer: NodeJS.Timeout;
    cancel: () => void;
}

interface Shard {
    id: string;
    port: number;
    preparingHeavy: boolean;
    preparingLight: number;
    lightStartsAheadOfHeavy: number;
    queue: Pending[];
    healthy: boolean;
    booted: boolean;
    unreachable: boolean;
    polling: boolean;
    owners: number;
}

class RequestError extends Error {
    constructor(readonly status: number, readonly code: string) { super(code); }
}

function json(res: ServerResponse, status: number, data: object, close = false): void {
    if (res.destroyed || res.writableEnded) return;
    res.writeHead(status, {
        "content-type": "application/json",
        ...(close ? { connection: "close" } : {}),
        ...(status === 503 ? { "retry-after": "1" } : {}),
    });
    res.end(JSON.stringify(data));
}

function fail(res: ServerResponse, status: number, type: string, close = true): void {
    json(res, status, { ok: false, error: { type } }, close);
}

function localOrigin(value: string): boolean {
    try {
        const url = new URL(value);
        return url.protocol === "http:" && (url.hostname === loopback || url.hostname === "localhost");
    } catch {
        return false;
    }
}

function trustedRequest(req: IncomingMessage): boolean {
    return req.socket.remoteAddress === loopback && typeof req.headers.host === "string" &&
        localOrigin(`http://${req.headers.host}`) && (!req.headers.origin || localOrigin(req.headers.origin)) &&
        req.headers["x-bili-tunnel"] === undefined;
}

const hopHeaders = new Set(["connection", "keep-alive", "proxy-connection", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "expect", "x-bili-pool-owner", "x-bili-pool-local-ms", "x-bili-pool-shard"]);

function endToEndHeaders(headers: IncomingHttpHeaders): IncomingHttpHeaders {
    const connection = new Set(headers.connection?.split(",").map((name) => name.trim().toLowerCase()));
    return Object.fromEntries(Object.entries(headers).filter(([name]) => !hopHeaders.has(name) && !connection.has(name)));
}

async function managementBody(req: IncomingMessage): Promise<{ bytes: Buffer; session: string }> {
    if (req.headers["content-encoding"] !== undefined) throw new RequestError(415, "pool_management_encoding");
    if (req.headers.expect === "100-continue") throw new RequestError(417, "pool_management_expect");
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of req.iterator({ destroyOnReturn: false })) {
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        total += bytes.length;
        if (total > managementLimit) throw new RequestError(413, "pool_management_body_limit");
        chunks.push(bytes);
    }
    const bytes = Buffer.concat(chunks, total);
    let call: Record<string, unknown> | null;
    try { call = JSON.parse(bytes.toString("utf8")); } catch { throw new RequestError(400, "pool_management_json"); }
    if (!call || typeof call !== "object" || Array.isArray(call)) throw new RequestError(400, "pool_management_json");
    const session = typeof call.conversationId === "string" ? call.conversationId.trim() : "";
    if (!session) throw new RequestError(400, "pool_session_id_required");
    return { bytes, session };
}

function stampQueueTiming(res: ServerResponse, reason: AdmissionReason, enqueuedAt: number): void {
    const elapsed = (performance.now() - enqueuedAt).toFixed(2);
    res.setHeader("server-timing", `bili-pool-queue;dur=${elapsed};desc="${reason}"`);
}

function protectLightStreamStart(reply: IncomingMessage, res: ServerResponse, prepared: () => void): void {
    const framer = createSseFramer();
    const decoder = new StringDecoder("utf8");
    let inspected = 0;
    const finish = () => {
        clearTimeout(timer);
        reply.removeListener("data", observe);
        res.removeListener("close", finish);
        prepared();
    };
    const observe = (chunk: Buffer) => {
        // Inspect only a bounded prefix. Forward the original chunks with backpressure.
        const prefix = chunk.subarray(0, 64 * 1024 - inspected);
        inspected += prefix.length;
        for (const frame of framer.push(decoder.write(prefix))) {
            const data = sseEventData(frame);
            if (data === null) continue;
            try {
                const event = JSON.parse(data) as { type?: string; delta?: unknown; item?: { type?: string } } | null;
                if ((event?.type === "response.output_text.delta" && typeof event.delta === "string" && event.delta.length > 0) ||
                    (event?.type === "response.output_item.added" && event.item?.type === "function_call")) {
                    finish();
                    return;
                }
            } catch { /* observe the next frame */ }
        }
        if (inspected === 64 * 1024) reply.removeListener("data", observe);
    };
    const timer = setTimeout(finish, lightStreamStartGraceMs);
    res.once("close", finish);
    reply.on("data", observe);
}

function proxy(
    shard: Shard, req: IncomingMessage, res: ServerResponse, path: string,
    prepared: () => void, bytes?: Buffer, model?: "light" | "heavy",
): void {
    if (res.destroyed) { prepared(); return; }
    if (shard.unreachable) {
        prepared();
        fail(res, 503, "pool_shard_unavailable");
        return;
    }
    const headers = endToEndHeaders(req.headers);
    if (bytes) headers["content-length"] = String(bytes.length);
    let receivedHeaders = false;
    const target = request({ hostname: loopback, port: shard.port, method: req.method, path, headers, agent: false }, (reply) => {
        receivedHeaders = true;
        if (res.destroyed) { prepared(); reply.destroy(); return; }
        const outgoing = endToEndHeaders(reply.headers);
        if (model !== undefined) {
            const timings = [outgoing["server-timing"], res.getHeader("server-timing")];
            outgoing["server-timing"] = timings.filter((value) => value !== undefined).join(", ");
        }
        outgoing["x-bili-pool-shard"] = shard.id;
        res.writeHead(reply.statusCode ?? 502, outgoing);
        res.flushHeaders();
        reply.on("error", () => res.destroy());
        if (model === "light" && reply.headers["content-type"]?.startsWith("text/event-stream")) {
            protectLightStreamStart(reply, res, prepared);
        } else {
            prepared();
        }
        reply.pipe(res);
    });
    const close = () => {
        if (!res.writableFinished) target.destroy();
        if (!receivedHeaders) prepared();
    };
    res.once("close", close);
    req.once("error", () => target.destroy());
    target.once("error", (error: NodeJS.ErrnoException) => {
        const refused = !receivedHeaders && error.code === "ECONNREFUSED";
        if (refused) {
            shard.healthy = false;
            shard.unreachable = true;
        }
        prepared();
        if (res.headersSent) res.destroy();
        else fail(res, refused ? 503 : 502, "pool_shard_unavailable");
    });
    if (bytes) target.end(bytes);
    else {
        if (req.headers.expect === "100-continue") res.writeContinue();
        req.pipe(target);
    }
}

async function main(config: Config): Promise<void> {
    const limits = {
        heavyBytes: config.heavyBytes ?? 8 * MiB,
        maxQueued: config.maxQueued ?? 32,
        maxQueuedBytes: config.maxQueuedBytes ?? 256 * MiB,
        queueTimeoutMs: config.queueTimeoutMs ?? 20_000,
    };
    if (Object.values(limits).some((value) => !Number.isSafeInteger(value) || value <= 0) ||
        !Array.isArray(config.shards) || config.shards.length === 0 ||
        !Number.isInteger(config.port) || config.port < 0 || config.port > 65535 || !config.routesFile) {
        throw new Error("invalid experimental session pool configuration");
    }
    const shards = new Map<string, Shard>();
    const ports = new Set<number>();
    for (const { id, port } of config.shards) {
        if (typeof id !== "string" || !id || shards.has(id) || ports.has(port) || port === config.port || !Number.isInteger(port) || port < 1 || port > 65535) {
            throw new Error("shards must use unique ids and loopback ports");
        }
        shards.set(id, { id, port, preparingHeavy: false, preparingLight: 0, lightStartsAheadOfHeavy: 0,
            queue: [], healthy: false, booted: false, unreachable: true, polling: false, owners: 0 });
        ports.add(port);
    }
    const routesFile = await realpath(config.routesFile);
    // SQLite releases its write lock on process exit, including a hard crash.
    const ownerLock = new DatabaseSync(`${routesFile}.lock`, { timeout: 0 });
    ownerLock.exec("BEGIN IMMEDIATE");
    const owners = new Map<string, string>();
    for (const [id, owner] of Object.entries(JSON.parse(await readFile(routesFile, "utf8")) as Record<string, string>)) {
        const shard = shards.get(owner);
        if (!id || !shard) throw new Error("owner map refers to an unknown shard");
        owners.set(id, owner);
        shard.owners++;
    }

    let ownerWrites: Promise<unknown> = Promise.resolve();
    let pendingClaims = 0;
    function claim(session: string, create: boolean): Promise<Shard> {
        const known = owners.get(session);
        if (known !== undefined) {
            const shard = shards.get(known)!;
            if (shard.unreachable) return Promise.reject(new RequestError(503, "pool_shard_unavailable"));
            return Promise.resolve(shard);
        }
        if (!create) return Promise.reject(new RequestError(404, "pool_unknown_session"));
        if (pendingClaims >= limits.maxQueued) return Promise.reject(new RequestError(503, "pool_claim_budget"));
        pendingClaims++;
        const operation = ownerWrites.then(async () => {
            const existing = owners.get(session);
            if (existing !== undefined) return shards.get(existing)!;
            const score = (shard: Shard) => shard.queue.length + shard.preparingLight + Number(shard.preparingHeavy);
            const chosen = [...shards.values()].filter((shard) => shard.healthy)
                .sort((a, b) => score(a) - score(b) || a.owners - b.owners)[0];
            if (!chosen) throw new RequestError(503, "pool_no_ready_shard");
            // Commit ownership before the first request can reach the shard.
            const next = Object.fromEntries([...owners, [session, chosen.id]]);
            const staging = `${routesFile}.${randomUUID()}.tmp`;
            try {
                await writeFile(staging, JSON.stringify(next) + "\n", { flag: "wx", flush: true });
                await rename(staging, routesFile);
            } catch (error) {
                await unlink(staging).catch(() => undefined);
                throw error;
            }
            owners.set(session, chosen.id);
            chosen.owners++;
            return chosen;
        }).finally(() => { pendingClaims--; });
        ownerWrites = operation.catch(() => undefined);
        return operation;
    }

    let queued = 0;
    let queuedBytes = 0;
    let admittedHeavy = 0;
    let waitedHeavy = 0;
    let rejected = 0;
    function detach(shard: Shard, job: Pending): void {
        shard.queue.splice(shard.queue.indexOf(job), 1);
        queued--;
        queuedBytes -= job.bytes;
        clearTimeout(job.timer);
        job.res.removeListener("close", job.cancel);
    }
    function drain(shard: Shard): void {
        // Keep a session's requests in order while they are waiting. Dispatched
        // requests use bili's existing per-session lock and SSE concurrency.
        const seen = new Set<string>();
        let light: Pending | undefined;
        let heavy: Pending | undefined;
        for (const job of shard.queue) {
            if (seen.has(job.session)) continue;
            seen.add(job.session);
            if (job.heavy) heavy ??= job;
            else light ??= job;
            if (light && heavy) break;
        }
        if (!heavy || shard.preparingHeavy) shard.lightStartsAheadOfHeavy = 0;
        if (heavy && !shard.preparingHeavy && (!light || shard.lightStartsAheadOfHeavy >= lightPreparingLimit)) {
            // Let the lights already preparing finish, then give the heavy a turn.
            if (shard.preparingLight > 0) return;
            shard.lightStartsAheadOfHeavy = 0;
            launch(shard, heavy);
            drain(shard);
        } else if (light && shard.preparingLight < lightPreparingLimit) {
            if (heavy && !shard.preparingHeavy) shard.lightStartsAheadOfHeavy++;
            launch(shard, light);
            drain(shard);
        }
    }
    function launch(shard: Shard, job: Pending): void {
        detach(shard, job);
        if (job.res.destroyed) return;
        stampQueueTiming(job.res, job.reason, job.enqueuedAt);
        if (job.heavy) { shard.preparingHeavy = true; admittedHeavy++; }
        else shard.preparingLight++;
        let finished = false;
        const prepared = () => {
            if (finished) return;
            finished = true;
            if (job.heavy) shard.preparingHeavy = false;
            else shard.preparingLight--;
            setImmediate(() => drain(shard));
        };
        proxy(shard, job.req, job.res, job.req.url!, prepared, undefined, job.heavy ? "heavy" : "light");
    }
    function enqueue(shard: Shard, session: string, req: IncomingMessage, res: ServerResponse): void {
        const enqueuedAt = performance.now();
        const contentLength = Number(req.headers["content-length"] ?? NaN);
        const unknownLength = !Number.isSafeInteger(contentLength) || contentLength < 0;
        const encoded = req.headers["content-encoding"] !== undefined;
        const reason = encoded ? "encoded-body" : unknownLength ? "unknown-length"
            : contentLength >= limits.heavyBytes ? "large-body" : "small-body";
        const heavy = reason !== "small-body";
        const bytes = encoded || unknownLength ? limits.maxQueuedBytes : contentLength;
        const cancel = () => { detach(shard, job); drain(shard); };
        const timer = setTimeout(() => {
            cancel();
            rejected++;
            if (res.destroyed) return;
            stampQueueTiming(res, reason, enqueuedAt);
            fail(res, 503, "pool_queue_timeout");
        }, limits.queueTimeoutMs);
        const job: Pending = { session, reason, heavy, bytes, enqueuedAt, req, res, timer, cancel };
        req.pause();
        res.once("close", cancel);
        queued++;
        queuedBytes += bytes;
        shard.queue.push(job);
        drain(shard);
        // A request dispatched in this turn needs no waiting upload budget.
        if (!shard.queue.includes(job)) return;
        if (queued > limits.maxQueued || queuedBytes > limits.maxQueuedBytes) {
            cancel();
            rejected++;
            stampQueueTiming(res, reason, enqueuedAt);
            fail(res, 503, "pool_queue_budget");
            return;
        }
        if (heavy) waitedHeavy++;
    }

    async function probe(shard: Shard): Promise<void> {
        if (shard.polling) return;
        shard.polling = true;
        try {
            const reply = await fetch(`http://${loopback}:${shard.port}${healthPath}`, { redirect: "error", signal: AbortSignal.timeout(900) });
            const health = await reply.json() as { ok?: boolean };
            shard.healthy = reply.ok && health.ok === true;
            shard.booted ||= shard.healthy;
            shard.unreachable = false;
        } catch (error) {
            shard.healthy = false;
            const cause = (error as { cause?: { code?: string } }).cause;
            shard.unreachable = cause?.code === "ECONNREFUSED";
        } finally {
            shard.polling = false;
        }
    }

    const startedAt = Date.now();
    const instanceId = randomUUID();
    let manifest: object | undefined;
    async function loadManifest(): Promise<object> {
        if (manifest !== undefined) return manifest;
        const shard = [...shards.values()].find((entry) => entry.healthy);
        if (!shard) throw new RequestError(503, "pool_no_ready_shard");
        try {
            const response = await fetch(`http://${loopback}:${shard.port}${manifestPath}`, { redirect: "error", signal: AbortSignal.timeout(1500) });
            if (!response.ok) throw new Error("manifest request failed");
            manifest = await response.json() as object;
            return manifest;
        } catch {
            throw new RequestError(503, "pool_manifest_unavailable");
        }
    }
    async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
        if (!trustedRequest(req)) throw new RequestError(403, "pool_loopback_required");
        if (!req.url?.startsWith("/") || req.url.startsWith("//")) throw new RequestError(400, "pool_origin_form_required");
        const url = new URL(req.url, `http://${loopback}`);
        if (req.method === "GET" && url.pathname === healthPath) {
            json(res, 200, { ok: true, pid: process.pid, instanceId, startedAt, uptimeMs: Math.round(performance.now()) });
        } else if (req.method === "GET" && url.pathname === "/__bili/pool/status") {
            const snapshot = [...shards.values()].map(({ id, healthy, preparingHeavy, preparingLight, owners, queue }) => ({
                id, ready: healthy, preparingHeavy, preparingLight, owners, queued: queue.length,
            }));
            json(res, 200, { ok: snapshot.some((shard) => shard.ready), shards: snapshot, queued, queuedBytes, waitedHeavy, admittedHeavy, rejected });
        } else if (req.method === "GET" && url.pathname === manifestPath) {
            json(res, 200, await loadManifest());
        } else if (req.method === "GET" && url.pathname === statusPath) {
            const session = url.searchParams.get("conversationId")?.trim() ?? "";
            if (session === "zcode" && url.searchParams.get("fallback") === "latest" && !owners.has(session)) {
                const booted = [...shards.values()].some((shard) => shard.booted && !shard.unreachable);
                json(res, booted ? 404 : 503, { ok: false, error: booted ? "no explicit session" : "pool starting or unavailable" });
                return;
            }
            const shard = await claim(session, false);
            url.searchParams.delete("fallback");
            proxy(shard, req, res, url.pathname + url.search, () => undefined);
        } else if (req.method === "POST" && (url.pathname === registerPath || url.pathname === toolPath)) {
            const { bytes, session } = await managementBody(req);
            const shard = await claim(session, url.pathname === registerPath);
            proxy(shard, req, res, url.pathname, () => undefined, bytes);
        } else if (req.method === "POST" && req.headers["x-bili-plugin"] === "zcode" &&
            !url.pathname.startsWith("/__") && url.pathname.endsWith("/responses")) {
            const session = clientConversationHeader(req.headers);
            if (!session) throw new RequestError(400, "pool_session_id_required");
            const shard = await claim(session, true);
            if (!res.destroyed) enqueue(shard, session, req, res);
        } else {
            throw new RequestError(404, "pool_route_outside_experiment");
        }
    }

    const serve = (req: IncomingMessage, res: ServerResponse) => void handle(req, res).catch((error: unknown) => {
        if (error instanceof RequestError) fail(res, error.status, error.code);
        else fail(res, 500, "pool_internal_error");
    });
    const server = createServer({ headersTimeout: 10_000, requestTimeout: 120_000 }, serve);
    server.on("checkContinue", serve);
    const poll = () => { for (const shard of shards.values()) void probe(shard); };
    const pollTimer = setInterval(poll, 1_000).unref();
    server.on("close", () => {
        clearInterval(pollTimer);
        void ownerWrites.then(() => ownerLock.close());
    });
    await Promise.all([...shards.values()].map(probe));
    server.listen(config.port, loopback, () => {
        const address = server.address();
        if (address && typeof address !== "string") process.stdout.write(`bili session pool listening on http://${loopback}:${address.port}\n`);
    });
    for (const name of ["SIGINT", "SIGTERM"] as const) {
        process.once(name, () => { server.close(); server.closeAllConnections(); });
    }
}

const config = JSON.parse(await readFile(process.argv[2]!, "utf8")) as Config;
await main(config);
