import { createHash, randomUUID } from "node:crypto";
import { closeSync, fsyncSync, linkSync, lstatSync, openSync, readFileSync, readdirSync, realpathSync, statSync, unlinkSync, writeFileSync } from "node:fs";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { createStorageCodec, ENCRYPT_MAGIC } from "../src/encrypt.js";

const usage = `Usage: import-zcode-pool-owners --sessions-dir <stopped snapshot sessions directory>
  --shard <original shard ID> --output <new staging directory>/routes.json
  [--plugin-conversations <snapshot plugin-conversations.json>]
The sessions directory contains index.db and/or session envelopes. Checkpoint SQLite before taking the snapshot.
The destination must be absent and outside the snapshot. Activate it only after a successful exit, with the gateway stopped.`;

interface Options {
    sessionsDir: string;
    pluginConversations?: string;
    shard: string;
    output: string;
}

type Problem = "corruptIndex" | "uncheckpointedIndex" | "unreadableSnapshot" | "corruptPluginTable"
    | "corruptBindings" | "unknownBindings" | "conflictingKeys" | "pluginSelfBindings"
    | "corruptEnvelopes" | "encryptedEnvelopes" | "outputExists" | "invalidOutput";
interface Report {
    status: "staged" | "blocked";
    sessions: number;
    routes: number;
    issues: Partial<Record<Problem, number>>;
}
interface Binding {
    id: string;
    sessionId: string;
}
interface DatedBinding extends Binding {
    lastSeen: number;
}

function record(value: unknown): Record<string, unknown> | undefined {
    return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function isId(value: unknown): value is string {
    return typeof value === "string" && value.length > 0 && value === value.trim() && value.isWellFormed() && !/[\u0000-\u001f\u007f]/.test(value);
}

function fileInfo(file: string) {
    try {
        return lstatSync(file);
    } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        return undefined;
    }
}

// Mirrors session.ts canonicalIdOf without importing the session runtime.
function canonicalIdOf(id: string, stored: unknown): string {
    if (id.startsWith("pfa-")) return id;
    if (typeof stored === "string" && stored.length > 0) return stored;
    return `pfa-${createHash("sha256").update(`legacy:${id}`).digest("hex").slice(0, 16)}`;
}

function readPluginTable(raw: unknown, legacyNow: number | undefined, note: (issue: Problem) => void): Map<string, DatedBinding> {
    let table: Record<string, unknown> | undefined;
    if (typeof raw === "string") {
        try { table = record(JSON.parse(raw)); } catch { /* Report categories without input text. */ }
    }
    const bindings = new Map<string, DatedBinding>();
    if (!table) {
        note("corruptPluginTable");
        return bindings;
    }
    for (const [id, value] of Object.entries(table)) {
        const entry = record(value);
        const lastSeen = entry?.lastSeen === undefined ? legacyNow : entry.lastSeen;
        if (!isId(id) || !isId(entry?.sessionId) || typeof lastSeen !== "number" || !Number.isFinite(lastSeen)) {
            note("corruptBindings");
        } else {
            bindings.set(id, { id, sessionId: entry.sessionId, lastSeen });
        }
    }
    return bindings;
}

const envelopeCodec = createStorageCodec({ compress: true })!;

function readEnvelope(file: string, note: (issue: Problem) => void) {
    const bytes = readFileSync(file);
    if (bytes.subarray(0, ENCRYPT_MAGIC.length).equals(ENCRYPT_MAGIC)) {
        note("encryptedEnvelopes");
        return undefined;
    }
    const parsed = parseEnvelope(file, bytes);
    if (!parsed) note("corruptEnvelopes");
    return parsed;
}

function parseEnvelope(file: string, bytes: Buffer) {
    try {
        const raw = record(JSON.parse(envelopeCodec.decode(bytes)));
        const payload = raw && Object.hasOwn(raw, "payload") ? record(raw.payload) : raw;
        if (!payload || !isId(payload.id) || !Array.isArray(record(payload.state)?.blocks)
            || (raw !== payload && raw?.id !== payload.id)) return undefined;
        const metadata = record(payload.metadata);
        const meta = record(payload.meta);
        if ((payload.metadata != null && !metadata) || (payload.meta != null && !meta)) return undefined;
        const protocol = meta?.protocol ?? payload.protocol;
        const origin = meta?.upstreamOrigin ?? payload.upstreamOrigin;
        if ((protocol != null && typeof protocol !== "string") || (origin != null && typeof origin !== "string")) return undefined;
        const flat = createHash("sha256").update(payload.id).digest("hex").slice(0, 24);
        let host = "unknown";
        if (typeof origin === "string" && origin) {
            try { host = new URL(origin).hostname.replace(/[^a-zA-Z0-9.-]/g, "-").slice(0, 48) || "unknown"; }
            catch { host = `unknown-${createHash("sha256").update(origin).digest("hex").slice(0, 6)}`; }
        }
        const name = basename(file).replace(/(?:\.fb)?\.json$/, "");
        if (name !== flat && (!protocol || name !== `${host}_${flat}`)) return undefined;
        const lastSeen = payload.savedAt ?? raw?.savedAt ?? 0;
        if (typeof lastSeen !== "number" || !Number.isFinite(lastSeen)) return undefined;
        return { id: payload.id, canonical: metadata?.canonicalId, label: meta ? meta.label : payload.label, lastSeen };
    } catch {
        return undefined;
    }
}

export function importOwners(options: Options): Report {
    const report: Report = { status: "blocked", sessions: 0, routes: 0, issues: {} };
    const note = (issue: Problem) => { report.issues[issue] = (report.issues[issue] ?? 0) + 1; };
    const sessions = new Set<string>();
    const claims = new Map<string, string>();
    const conflicts = new Set<string>();
    const unknownKeys = new Set<string>();
    function unknown(id: string): void {
        unknownKeys.add(id);
        note("unknownBindings");
    }
    function claim(id: string, sessionId: string): void {
        const previous = claims.get(id);
        if (previous === undefined) claims.set(id, sessionId);
        else if (previous !== sessionId) conflicts.add(id);
    }
    function session(id: unknown, storedCanonical: unknown): void {
        if (!isId(id)) return note("corruptBindings");
        sessions.add(id);
        claim(id, id);
        const canonical = canonicalIdOf(id, storedCanonical);
        if (!isId(canonical)) return note("corruptBindings");
        claim(canonical, id);
    }

    let sessionsDir: string;
    let coldDir: string;
    let pluginConversations: string | undefined;
    try {
        const root = resolve(options.sessionsDir);
        sessionsDir = realpathSync(root);
        if (!statSync(sessionsDir).isDirectory()) throw new Error();
        coldDir = fileInfo(`${root}-cold`) ? realpathSync(`${root}-cold`) : `${sessionsDir}-cold`;
        if (options.pluginConversations !== undefined) pluginConversations = realpathSync(options.pluginConversations);
    } catch {
        note("unreadableSnapshot");
        return report;
    }
    let output: string;
    try {
        const parent = realpathSync(dirname(resolve(options.output)));
        output = join(parent, basename(options.output));
        for (const dir of [sessionsDir, coldDir]) {
            const path = relative(dir, output);
            if (path === "" || (!isAbsolute(path) && path !== ".." && !path.startsWith(`..${sep}`))) throw new Error();
        }
        if (!isId(options.shard) || basename(output) !== "routes.json") throw new Error();
        if (fileInfo(output) || fileInfo(`${output}.lock`)) {
            note("outputExists");
            return report;
        }
    } catch {
        note("invalidOutput");
        return report;
    }

    const conversationRows: Binding[] = [];
    const indexedLabels: Array<{ id: unknown; label: unknown; lastSeen: unknown }> = [];
    let kv = new Map<string, DatedBinding>();
    const indexFile = join(sessionsDir, "index.db");
    try {
        const index = fileInfo(indexFile);
        const sidecars = [fileInfo(`${indexFile}-wal`), fileInfo(`${indexFile}-journal`)];
        if (!index && (sidecars.some(Boolean) || fileInfo(`${indexFile}-shm`))) throw new Error();
        // SQLite immutable mode can ignore WAL. Require a checkpointed snapshot before using it.
        if (sidecars.some((info) => info && (!info.isFile() || info.size > 0))) {
            note("uncheckpointedIndex");
        } else if (index) {
            if (!index.isFile() || index.size === 0) throw new Error();
            const uri = pathToFileURL(indexFile);
            uri.searchParams.set("immutable", "1");
            const db = new DatabaseSync(uri.href, { readOnly: true });
            try {
                const tables = new Set(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'").all().map((row) => row.name));
                for (const row of db.prepare(`SELECT session_id, label, updated_at,
                    instr(session_id, char(0)) OR instr(label, char(0)) AS has_nul,
                    CASE WHEN instr(metadata_json, char(0)) = 0 AND json_valid(metadata_json) THEN
                        CASE WHEN json_type(metadata_json) = 'object' THEN
                            (SELECT CASE WHEN count(*) > 1 THEN NULL WHEN max(type) = 'text' THEN json_quote(max(value)) ELSE 'null' END
                             FROM json_each(metadata_json) WHERE key = 'canonicalId')
                        END
                    END AS canonical_json FROM sessions`).iterate()) {
                    if (row.has_nul || typeof row.canonical_json !== "string") note("corruptBindings");
                    else session(row.session_id, JSON.parse(row.canonical_json));
                    if (row.label !== null && row.label !== "" && row.label !== row.session_id) {
                        indexedLabels.push({ id: row.session_id, label: row.label, lastSeen: row.updated_at });
                    }
                }
                if (tables.has("conversations")) {
                    for (const row of db.prepare(`SELECT namespace, conversation_id, session_id,
                        instr(namespace, char(0)) OR instr(conversation_id, char(0)) OR instr(session_id, char(0)) AS has_nul
                        FROM conversations`).iterate()) {
                        if (row.has_nul || !isId(row.namespace) || !isId(row.conversation_id) || !isId(row.session_id)) note("corruptBindings");
                        else conversationRows.push({ id: row.conversation_id, sessionId: row.session_id });
                    }
                }
                if (tables.has("kv_store")) {
                    const rows = db.prepare(`SELECT CASE WHEN instr(value_json, char(0)) = 0 THEN value_json END AS value_json
                        FROM kv_store WHERE namespace = ? AND key = ?`).all("plugin-conversations", "table");
                    if (rows.length > 1) note("corruptPluginTable");
                    else if (rows.length === 1) kv = readPluginTable(rows[0].value_json, undefined, note);
                }
            } finally {
                db.close();
            }
        }
    } catch {
        note("corruptIndex");
    }

    const labels: DatedBinding[] = [];
    const envelopeIds = new Set<string>();
    function label(id: string, value: unknown, lastSeen: unknown): void {
        if (value == null || value === "" || value === id || id.startsWith("pfa-")) return;
        if (!isId(value) || typeof lastSeen !== "number" || !Number.isFinite(lastSeen)) note("corruptBindings");
        else labels.push({ id: value, sessionId: id, lastSeen });
    }
    try {
        const dirs = [sessionsDir];
        if (sessionsDir !== coldDir && fileInfo(coldDir)) dirs.push(coldDir);
        while (dirs.length > 0) {
            for (const entry of readdirSync(dirs.pop()!, { withFileTypes: true })) {
                if (entry.name.startsWith(".tmp-")) continue;
                const file = join(entry.parentPath, entry.name);
                if (entry.isDirectory()) dirs.push(file);
                else if (entry.name.endsWith(".json") && !entry.name.endsWith(".content-store.json") && file !== pluginConversations) {
                    if (!entry.isFile()) {
                        note("unreadableSnapshot");
                        continue;
                    }
                    const envelope = readEnvelope(file, note);
                    if (!envelope) continue;
                    envelopeIds.add(envelope.id);
                    session(envelope.id, envelope.canonical);
                    label(envelope.id, envelope.label, envelope.lastSeen);
                }
            }
        }
    } catch {
        note("unreadableSnapshot");
    }
    for (const row of indexedLabels) {
        if (typeof row.id === "string" && envelopeIds.has(row.id)) label(row.id, row.label, row.lastSeen);
    }

    const legacy = new Map<string, DatedBinding>();
    const labelTies = new Set<string>();
    for (const binding of labels) {
        if (sessions.has(binding.id)) continue;
        const previous = legacy.get(binding.id);
        if (!previous || binding.lastSeen > previous.lastSeen) {
            legacy.set(binding.id, binding);
            labelTies.delete(binding.id);
        } else if (binding.lastSeen === previous.lastSeen && binding.sessionId !== previous.sessionId) {
            labelTies.add(binding.id);
        }
    }
    for (const id of labelTies) conflicts.add(id);
    for (const { id, sessionId } of legacy.values()) claim(id, sessionId);
    for (const { id, sessionId } of conversationRows) {
        if (sessions.has(sessionId)) claim(id, sessionId);
        else unknown(id);
    }

    let plugin = new Map<string, DatedBinding>();
    if (pluginConversations !== undefined) {
        try {
            if (!statSync(pluginConversations).isFile()) throw new Error();
            plugin = readPluginTable(readFileSync(pluginConversations, "utf8"), Date.now(), note);
        } catch {
            note("unreadableSnapshot");
        }
    }
    // Mirrors hydratePluginConversationsUnified: newer lastSeen wins, with KV winning ties.
    for (const [id, binding] of kv) {
        const previous = plugin.get(id);
        if (!previous || binding.lastSeen >= previous.lastSeen) plugin.set(id, binding);
    }
    for (const { id, sessionId } of plugin.values()) {
        if (sessions.has(id)) {
            if (id !== sessionId) note("pluginSelfBindings");
            continue;
        }
        const target = sessions.has(sessionId) ? sessionId : legacy.get(sessionId)?.sessionId;
        if (target === undefined) unknown(id);
        else claim(id, target);
    }
    for (const id of unknownKeys) if (claims.has(id)) conflicts.add(id);

    if (conflicts.size > 0) report.issues.conflictingKeys = conflicts.size;
    report.sessions = sessions.size;
    report.routes = claims.size - conflicts.size;
    if (Object.keys(report.issues).some((key) => key !== "unknownBindings" && key !== "pluginSelfBindings")) return report;

    const routes = Object.fromEntries([...claims.keys()].sort().map((id) => [id, options.shard]));
    const draft = join(dirname(output), `.routes-${randomUUID()}.tmp`);
    let drafted = false;
    try {
        const fd = openSync(draft, "wx", 0o600);
        drafted = true;
        try {
            writeFileSync(fd, JSON.stringify(routes) + "\n");
            fsyncSync(fd);
        } finally {
            closeSync(fd);
        }
        linkSync(draft, output);
        report.status = "staged";
    } catch (error) {
        note((error as NodeJS.ErrnoException).code === "EEXIST" ? "outputExists" : "invalidOutput");
    } finally {
        if (drafted) {
            try { unlinkSync(draft); } catch { /* The staging file is already complete. */ }
        }
    }
    return report;
}

function cli(args: string[]): number {
    try {
        const { values } = parseArgs({ args, options: {
            help: { type: "boolean" }, "sessions-dir": { type: "string" },
            "plugin-conversations": { type: "string" }, shard: { type: "string" }, output: { type: "string" },
        } });
        if (values.help) {
            process.stdout.write(usage + "\n");
            return 0;
        }
        if (!values["sessions-dir"] || values["plugin-conversations"] === "" || !values.shard || !values.output) throw new Error();
        const report = importOwners({ sessionsDir: values["sessions-dir"], pluginConversations: values["plugin-conversations"],
            shard: values.shard, output: values.output });
        process.stdout.write(JSON.stringify(report) + "\n");
        return report.status === "staged" ? 0 : 1;
    } catch {
        process.stderr.write(usage + "\n");
        return 2;
    }
}

const isMain = (import.meta as ImportMeta & { main?: boolean }).main
    ?? (process.argv[1] !== undefined && pathToFileURL(process.argv[1]).href === import.meta.url);
if (isMain) process.exitCode = cli(process.argv.slice(2));
