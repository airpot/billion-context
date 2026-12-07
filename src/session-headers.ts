export const SESSION_POOL_LOCAL_MS_HEADER = "x-bili-pool-local-ms";
export const SESSION_POOL_OWNER_HEADER = "x-bili-pool-owner";

/** Pull a client-provided conversation signal from headers, if any. */
export function clientConversationHeader(headers: Record<string, string | string[] | undefined>): string | undefined {
    return conversationHeaderSource(headers)?.value;
}

/** Same header walk as clientConversationHeader, but also reports WHICH header
 *  won — needed by callers whose trust decision depends on the signal's origin
 *  (#1102), not just its value. */
export function conversationHeaderSource(headers: Record<string, string | string[] | undefined>): { name: string; value: string } | undefined {
    // x-bili-plugin-conversation first: a cooperative plugin's explicit
    // statement of which conversation it is driving (see src/plugin.ts).
    // It outranks every other signal — the plugin owns the session identity
    // in plugin mode (this is what fixes pi's content-fingerprint collision
    // risk for plugin-equipped agents). Honored ONLY when the plugin marker
    // header x-bili-plugin is present: the protocol always sends both
    // together, and trusting a plugin-protocol header from any client would
    // let an unauthenticated LAN client steer the proxy's session identity.
    // x-claude-code-session-id next: the CLI's true per-session UUID — the
    // strongest legacy signal. The name is client-specific, so no other agent
    // (opencode/codex/zcode/curl) ever hits it; their own headers are
    // unchanged below.
    // x-grok-session-id next: grok-shell (xAI's CLI) stamps its per-session
    // UUID on every model request (verified against grok-shell 1.0.34; the
    // parallel x-grok-conv-id carries the same value on the main conversation
    // and stays as a fallback — but the #6884 source audit found that on the
    // Responses-backend auxiliary paths it instead carries a TAGGED value
    // (recap-<uuid> / btw-<uuid>), so the session id is the only trustworthy
    // one there. Client-specific name — same trust class as the claude
    // header above: without it the request is anonymous and falls to
    // prefix-affinity, which forks every turn because grok-shell reorders
    // its replayed history head between turns.
    // x-mavis-session-id: MiniMax Code (mcode) stamps its per-conversation id
    // on every model request (#1050). Client-specific name — same trust class
    // as the headers above.
    // agent-session-id: goose stamps its sqlite sessions.id (default
    // YYYYMMDD_<n>, stable across restarts, survives compaction) on every model
    // request, BYOK and custom-provider paths included (#5825); a
    // user-overridden header name simply degrades this lane. Client-specific
    // name — same trust class as the headers above.
    // x-opencode-session-id: OpenCode 2.x stamps the request's OWN session id
    // here on every model request, while x-session-affinity / X-Session-Id /
    // x-opencode-session all carry the INHERITED cache-routing affinity
    // (parentID ?? fork source ?? own id — the provider prefix-cache grouping
    // key, verified against opencode core model-request.ts + affinity.ts).
    // Keying on the affinity would merge a parent and all of its subagent/
    // fork siblings onto one mutable ACP state (#2779). 1.x stamped its own
    // id into those affinity headers instead, so this restores 1.x isolation
    // for 2.x traffic and is inert for 1.x (header absent); root sessions are
    // unchanged either way (affinity === own id). Client-specific name — same
    // trust class as the headers above.
    // x-conversation-id: CodeBuddy (`bili n`) stamps its persisted
    // conversation object id on every model request — measured 2.181.0 across
    // fresh/-c/-r processes: stable across restarts, survives compaction; the
    // #5825 ledger records the source and join. Placed below stronger headers.
    // x-agent-task-id: GitHub Copilot — every model request (main + each
    // subagent) carries its own agent-task id; placed before the bare
    // `x-session-id` so a subagent task keys itself apart from its parent.
    const pluginMarker = typeof headers["x-bili-plugin"] === "string";
    const names = ["x-bili-plugin-conversation", "x-claude-code-session-id", "x-grok-session-id", "x-grok-conv-id", "x-mavis-session-id", "agent-session-id", "x-opencode-session-id", "x-session-affinity", "x-acp-session", "x-conversation-id", "x-agent-task-id", "x-session-id", "x-opencode-session", "session-id", "session_id"];
    for (const name of names) {
        if (name === "x-bili-plugin-conversation" && !pluginMarker) continue;
        const v = headers[name];
        if (typeof v === "string" && v.trim().length > 0) return { name, value: v.trim() };
    }
    return undefined;
}
