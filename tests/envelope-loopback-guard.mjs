import net from "node:net";
import dns from "node:dns";
import { syncBuiltinESMExports } from "node:module";

const allowed = (host) => host === "127.0.0.1" || host === "::1";
const denied = (host) => new Error(`test network guard: non-loopback destination ${String(host)} blocked`);
const originalConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args) {
    const first = args[0];
    if (first && typeof first === "object" && !Array.isArray(first) && first.path !== undefined) return originalConnect.apply(this, args);
    const options = Array.isArray(first) ? first[0] : first;
    const host = options && typeof options === "object" ? options.host ?? options.hostname : typeof args[1] === "string" ? args[1] : undefined;
    if (!allowed(host)) throw denied(host);
    return originalConnect.apply(this, args);
};
const originalListen = net.Server.prototype.listen;
net.Server.prototype.listen = function (...args) {
    const first = args[0];
    if (first && typeof first === "object" && first.path !== undefined) return originalListen.apply(this, args);
    const host = first && typeof first === "object" ? first.host : typeof args[1] === "string" ? args[1] : undefined;
    if (!allowed(host)) throw denied(host);
    return originalListen.apply(this, args);
};
const originalLookup = dns.lookup;
dns.lookup = function (host, ...args) {
    if (!allowed(host)) throw denied(host);
    return originalLookup.call(this, host, ...args);
};
for (const name of ["resolve", "resolve4", "resolve6", "resolveAny", "resolveCaa", "resolveCname", "resolveMx", "resolveNaptr", "resolveNs", "resolvePtr", "resolveSoa", "resolveSrv", "resolveTxt", "reverse", "lookupService"]) {
    if (typeof dns[name] === "function") dns[name] = (host) => { throw denied(host); };
    if (typeof dns.promises[name] === "function") dns.promises[name] = async (host) => { throw denied(host); };
    if (typeof dns.Resolver.prototype[name] === "function") dns.Resolver.prototype[name] = (host) => { throw denied(host); };
    if (typeof dns.promises.Resolver.prototype[name] === "function") dns.promises.Resolver.prototype[name] = async (host) => { throw denied(host); };
}
const originalLookupPromise = dns.promises.lookup;
dns.promises.lookup = async function (host, ...args) {
    if (!allowed(host)) throw denied(host);
    return originalLookupPromise.call(this, host, ...args);
};
syncBuiltinESMExports();
