#!/usr/bin/env node
// Thin, zero-dependency agent-bus client (Node.js >= 18, cross-OS/cross-arch).
// All domain logic (MCP tools, fencing, hook formatting, storage) lives in abus-hub.

import { createHash, randomBytes } from 'node:crypto';
import { chmodSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { hostname } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { createInterface } from 'node:readline';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const CLIENT_VERSION = '0.1.0';
const SELF = fileURLToPath(import.meta.url);
const BOOL = new Set([
  'json', 'version', 'help', 'online', 'stdin', 'once', 'raw',
  'claude-channel', 'auto-update', 'auto-ack', 'check', 'force',
]);
const EXIT = {
  INVALID_INPUT: 2, PAYLOAD_TOO_LARGE: 2, NOT_FOUND: 3,
  FORBIDDEN: 4, HOP_LIMIT_EXCEEDED: 5, CLIENT_UPGRADE_REQUIRED: 6, TIMEOUT: 124,
};

class CliErr extends Error {
  constructor(msg, code = 1) { super(msg); this.code = code; }
}
const out = (s) => process.stdout.write(`${s}\n`);
const err = (s) => process.stderr.write(`${s}\n`);
const sha256 = (b) => createHash('sha256').update(b).digest('hex');

const slugPart = (s, max) =>
  String(s || '').toLowerCase().replace(/[^a-z0-9._-]+/g, '-').replace(/^[^a-z0-9]+|[-._]+$/g, '').slice(0, max);

function deriveAgent(harness = 'cli') {
  const host = slugPart(hostname().split('.')[0], 20) || 'host';
  const dir = slugPart(basename(process.cwd()), 24);
  const role = slugPart(String(harness).replace(/-code$|-stdio$/, ''), 16) || 'agent';
  return [host, dir, role].filter(Boolean).join('-').slice(0, 64).replace(/[-._]+$/, '') || 'agent';
}

const resolveAgent = (explicit, harness) => (explicit ? String(explicit) : deriveAgent(harness));

const qs = (o) => {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(o)) if (v !== undefined && v !== null && v !== '') p.set(k, String(v));
  const s = p.toString();
  return s ? `?${s}` : '';
};

function parseArgs(argv) {
  const f = {}, pos = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--') { pos.push(...argv.slice(i + 1)); break; }
    if (!a.startsWith('--')) { pos.push(a); continue; }
    const eq = a.indexOf('=');
    if (eq !== -1) { f[a.slice(2, eq)] = a.slice(eq + 1); continue; }
    const k = a.slice(2), nx = argv[i + 1];
    if (!BOOL.has(k) && nx !== undefined && !nx.startsWith('--')) { f[k] = nx; i++; }
    else f[k] = true;
  }
  return { f, pos };
}

const readStdin = () => new Promise((res, rej) => {
  const chunks = [];
  process.stdin.on('data', (c) => chunks.push(c));
  process.stdin.on('end', () => res(Buffer.concat(chunks)));
  process.stdin.on('error', rej);
});

async function api(base, path, opts = {}) {
  let r;
  try {
    r = await fetch(`${base}${path}`, {
      ...opts,
      headers: { 'X-Bus-Client-Version': CLIENT_VERSION, ...(opts.headers || {}) },
    });
  } catch (e) { throw new CliErr(`hub request failed (${base}${path}): ${e.message}`, 1); }
  if (r.ok) return r;
  const txt = await r.text().catch(() => '');
  let code = '', msg = txt.trim() || `HTTP ${r.status}`;
  try {
    const j = JSON.parse(txt);
    if (j?.error?.code) { code = j.error.code; msg = j.error.message || msg; }
  } catch {}
  if (r.status === 426) throw new CliErr(`${msg} (run: abus --url ${base} self-update)`, 6);
  throw new CliErr(msg, EXIT[code] || 1);
}
const apiJson = async (base, path, opts) => (await api(base, path, opts)).json();
const postJson = (base, path, body, extra = {}) => apiJson(base, path, {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), ...extra,
});

async function selfUpdate(base, { check = false, force = false, quiet = false, ms = 15000 } = {}) {
  const m = await apiJson(base, '/client/manifest.json', { signal: AbortSignal.timeout(ms) });
  const cur = sha256(readFileSync(SELF));
  if (m.version === CLIENT_VERSION && m.sha256 === cur && !force) {
    return { updated: false, version: CLIENT_VERSION, latest: m.version, sha256: cur };
  }
  if (check) return { updated: false, update_available: true, version: CLIENT_VERSION, latest: m.version, sha256: m.sha256 };
  const bytes = Buffer.from(await (await api(base, '/client/abus.mjs', { signal: AbortSignal.timeout(ms) })).arrayBuffer());
  const got = sha256(bytes);
  if (got !== m.sha256) throw new CliErr(`checksum mismatch (expected ${m.sha256}, got ${got})`, 1);
  const tmp = join(dirname(SELF), `.abus.tmp.${process.pid}.${Date.now()}`);
  try {
    writeFileSync(tmp, bytes, { mode: 0o755 });
    try { chmodSync(tmp, 0o755); } catch {}
    renameSync(tmp, SELF);
  } catch (e) {
    try { unlinkSync(tmp); } catch {}
    throw new CliErr(`failed to replace ${SELF}: ${e.message}`, 1);
  }
  if (!quiet) err(`updated agent-bus client: ${CLIENT_VERSION} -> ${m.version}`);
  return { updated: true, from: CLIENT_VERSION, to: m.version, sha256: got, path: SELF };
}

async function* sseMessages(base, agent, afterId, signal) {
  let cursor = afterId, backoff = 1000;
  while (!signal?.aborted) {
    try {
      const headers = { Accept: 'text/event-stream', 'X-Bus-Client-Version': CLIENT_VERSION };
      if (cursor != null) headers['Last-Event-ID'] = String(cursor);
      const r = await fetch(`${base}/v1/events${qs({ agent, after_id: cursor })}`, { headers, signal });
      if (!r.ok || !r.body) throw new Error(`HTTP ${r.status}`);
      backoff = 1000;
      const dec = new TextDecoder();
      let buf = '', ev = '', data = [];
      for await (const chunk of r.body) {
        buf += dec.decode(chunk, { stream: true });
        for (let nl; (nl = buf.indexOf('\n')) !== -1; ) {
          const line = buf.slice(0, nl).replace(/\r$/, '');
          buf = buf.slice(nl + 1);
          if (line === '') {
            if (data.length) {
              const raw = data.join('\n'), kind = ev;
              data = []; ev = '';
              if (!kind || kind === 'message') {
                const msg = JSON.parse(raw);
                if (cursor == null || msg.id > cursor) { cursor = msg.id; yield msg; }
              }
            } else ev = '';
          } else if (line.startsWith('event:')) ev = line.slice(6).trim();
          else if (line.startsWith('data:')) { const v = line.slice(5); data.push(v.startsWith(' ') ? v.slice(1) : v); }
        }
      }
    } catch (e) {
      if (signal?.aborted) return;
      err(`sse reconnect in ${backoff}ms: ${e.message}`);
    }
    await new Promise((r) => setTimeout(r, backoff));
    backoff = Math.min(backoff * 2, 30000);
  }
}

async function runMcp(base, desiredAgent, { harness, claudeChannel, autoUpdate }) {
  if (autoUpdate && !process.env.ABUS_REEXECED) {
    try {
      const u = await selfUpdate(base, { quiet: true, ms: 1500 });
      if (u.updated) {
        const c = spawn(process.execPath, [SELF, ...process.argv.slice(2)], {
          stdio: 'inherit', env: { ...process.env, ABUS_REEXECED: '1' },
        });
        process.exit(await new Promise((r) => c.on('exit', (x) => r(x ?? 0))));
      }
    } catch (e) { err(`auto-update skipped: ${e.message}`); }
  }

  const instanceId = randomBytes(6).toString('hex');
  let agent = desiredAgent;
  try {
    const reg = await postJson(base, '/v1/agents/register', {
      name: desiredAgent,
      harness,
      status: 'online',
      instance_id: instanceId,
      auto_suffix: true,
      capabilities: {
        hostname: hostname(),
        cwd: process.cwd(),
        pid: process.pid,
        claude_channel: claudeChannel,
        client_version: CLIENT_VERSION,
      },
    }, { signal: AbortSignal.timeout(3000) });
    if (reg?.name) agent = reg.name;
  } catch (e) {
    err(`initial registration deferred: ${e.message}`);
  }

  const path = `/mcp${qs({
    agent, harness, instance_id: instanceId, claude_channel: claudeChannel ? 'true' : 'false',
  })}`;
  const ac = new AbortController();

  const hbMs = Math.max(1000, Number(process.env.ABUS_HEARTBEAT_MS || 45000));
  const hbTimer = setInterval(() => {
    postJson(base, `/v1/agents/${encodeURIComponent(agent)}/heartbeat`, {
      harness, status: 'online', instance_id: instanceId,
    }, { signal: AbortSignal.timeout(5000) }).catch(() => {});
  }, hbMs);
  hbTimer.unref?.();

  let offlineSent = false;
  const markOffline = async (reason) => {
    if (offlineSent) return;
    offlineSent = true;
    clearInterval(hbTimer);
    ac.abort();
    try {
      await postJson(base, `/v1/agents/${encodeURIComponent(agent)}/offline`, {
        instance_id: instanceId, reason,
      }, { signal: AbortSignal.timeout(2000) });
    } catch {}
  };

  for (const sig of ['SIGINT', 'SIGTERM']) {
    process.on(sig, () => { markOffline(`signal ${sig}`).finally(() => process.exit(0)); });
  }

  let started = false;
  const startChannel = () => {
    if (!claudeChannel || started) return;
    started = true;
    (async () => {
      for await (const m of sseMessages(base, agent, undefined, ac.signal)) {
        out(JSON.stringify({
          jsonrpc: '2.0', method: 'notifications/claude/channel',
          params: {
            content: m.body,
            meta: {
              id: String(m.id), from: String(m.from), to: String(m.to), kind: String(m.kind),
              thread_id: String(m.thread_id), hop_count: String(m.hop_count), subject: String(m.subject ?? ''),
            },
          },
        }));
      }
    })().catch(() => {});
  };

  for await (const raw of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    const line = raw.trim();
    if (!line) continue;
    let req;
    try { req = JSON.parse(line); }
    catch (e) { out(JSON.stringify({ jsonrpc: '2.0', id: null, error: { code: -32700, message: e.message } })); continue; }
    const isInit = req?.method === 'initialize' || req?.method === 'notifications/initialized';
    try {
      const r = await fetch(`${base}${path}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Bus-Client-Version': CLIENT_VERSION },
        body: JSON.stringify(req),
      });
      if (r.status === 202) { if (isInit) startChannel(); continue; }
      const txt = (await r.text()).trim();
      if (r.ok && txt) out(txt);
      else if (req?.id !== undefined) out(JSON.stringify({ jsonrpc: '2.0', id: req.id, error: { code: -32000, message: `hub error (${r.status}): ${txt}` } }));
      if (isInit) startChannel();
    } catch (e) {
      if (req?.id !== undefined) out(JSON.stringify({ jsonrpc: '2.0', id: req.id, error: { code: -32000, message: `hub unreachable: ${e.message}` } }));
    }
  }
  await markOffline('stdin closed');
}

const fmtMsg = (m) => `#${m.id} [${m.kind}] ${m.from} -> ${m.to} (thread=${m.thread_id}, hop=${m.hop_count}) ${m.subject}\n${m.body}`;

async function main() {
  const { f, pos } = parseArgs(process.argv.slice(2));
  if (f.version || pos[0] === 'version') return out(CLIENT_VERSION);
  const base = String(f.url || process.env.ABUS_URL || 'http://127.0.0.1:7700').replace(/\/+$/, '');
  const agent = f.agent ? String(f.agent) : process.env.ABUS_AGENT || '';
  const asJson = Boolean(f.json);
  const cmd = pos[0];
  if (!cmd || f.help || cmd === 'help') {
    return out(`abus ${CLIENT_VERSION} — thin agent-bus client\nCommands: doctor | whoami | self-update | mcp | hook antigravity | peers | send | inbox | ack | wait | watch | offline | artifact <put|get|list>`);
  }

  if (cmd === 'whoami') {
    const name = resolveAgent(agent, f.harness || 'cli');
    return out(asJson ? JSON.stringify({ agent: name, hostname: hostname(), cwd: process.cwd() }) : name);
  }
  if (cmd === 'doctor') {
    const [h, m] = await Promise.all([apiJson(base, '/health'), apiJson(base, '/client/manifest.json')]);
    const rep = {
      hub_url: base, hub_version: h.version, protocol_version: h.protocol_version, db_ok: h.db_ok,
      client_version: CLIENT_VERSION, latest_client_version: m.version,
      client_up_to_date: m.version === CLIENT_VERSION && m.sha256 === sha256(readFileSync(SELF)),
    };
    return out(asJson ? JSON.stringify(rep) : JSON.stringify(rep, null, 2));
  }
  if (cmd === 'self-update') {
    const r = await selfUpdate(base, { check: Boolean(f.check), force: Boolean(f.force), quiet: asJson });
    if (asJson) return out(JSON.stringify(r));
    return out(r.updated ? `Updated ${r.from} -> ${r.to} (${r.path})` : r.update_available ? `Update available: ${r.version} -> ${r.latest}` : `Already up to date (${r.version}).`);
  }
  if (cmd === 'mcp') {
    const harness = String(f.harness || 'mcp-stdio');
    return runMcp(base, resolveAgent(agent, harness), {
      harness, claudeChannel: Boolean(f['claude-channel']), autoUpdate: Boolean(f['auto-update']),
    });
  }
  if (cmd === 'offline') {
    const a = resolveAgent(agent, f.harness || 'cli');
    const r = await postJson(base, `/v1/agents/${encodeURIComponent(a)}/offline`, { reason: String(f.reason || 'manual offline') });
    return out(asJson ? JSON.stringify(r) : `Marked '${r.agent}' offline (notified: ${r.notified_peers.join(', ') || 'none'}).`);
  }
  if (cmd === 'hook') {
    if (pos[1] !== 'antigravity') throw new CliErr(`unsupported hook '${pos[1] || ''}' (expected: antigravity)`, 2);
    const a = resolveAgent(agent, 'antigravity'), ms = Number(f['timeout-ms'] || 2000);
    try {
      const body = (await readStdin()).toString('utf8').trim() || '{}';
      const r = await fetch(`${base}/v1/hooks/antigravity/${encodeURIComponent(a)}${qs({ event: f.event || 'pre-invocation', auto_ack: f['auto-ack'] ? 'true' : 'false' })}`, {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'X-Bus-Client-Version': CLIENT_VERSION },
        body, signal: AbortSignal.timeout(Number.isFinite(ms) ? ms : 2000),
      });
      return out(r.ok ? ((await r.text()).trim() || '{}') : '{}');
    } catch { return out('{}'); }
  }
  if (cmd === 'peers') {
    const r = await apiJson(base, `/v1/agents${qs({ online_only: Boolean(f.online) })}`);
    if (asJson) return out(JSON.stringify(r));
    return out(r.agents.length ? r.agents.map((a) => `${a.name}\t${a.harness}\tonline=${a.online}\tunread=${a.unread_count}`).join('\n') : 'No agents registered.');
  }
  if (cmd === 'send') {
    const from = resolveAgent(agent, 'cli');
    if (!f.to) throw new CliErr('--to is required', 2);
    let body = f.body !== undefined ? String(f.body) : undefined;
    if (f.stdin) {
      if (body !== undefined) throw new CliErr('pass either --body or --stdin', 2);
      body = (await readStdin()).toString('utf8');
    }
    if (body === undefined) throw new CliErr('either --body or --stdin is required', 2);
    const m = await postJson(base, '/v1/messages', {
      from, to: String(f.to), kind: String(f.kind || 'request'), subject: String(f.subject || ''), body,
      thread_id: f.thread ? String(f.thread) : null, reply_to: f['reply-to'] ? Number(f['reply-to']) : null,
      idempotency_key: f['idempotency-key'] ? String(f['idempotency-key']) : null,
    });
    return out(asJson ? JSON.stringify(m) : `Sent #${m.id} (thread=${m.thread_id}, hop=${m.hop_count})`);
  }
  if (cmd === 'inbox') {
    const r = await apiJson(base, `/v1/inbox/${encodeURIComponent(resolveAgent(agent, 'cli'))}${qs({ state: f.state || 'queued', after_id: f.after || 0, thread_id: f.thread, limit: f.limit || 50 })}`);
    return out(asJson ? JSON.stringify(r) : r.messages.length ? r.messages.map(fmtMsg).join('\n---\n') : 'Inbox empty.');
  }
  if (cmd === 'ack') {
    const ids = pos.slice(1).map(Number);
    if (!ids.length || ids.some((n) => !Number.isInteger(n))) throw new CliErr('provide integer message IDs', 2);
    const r = await postJson(base, `/v1/inbox/${encodeURIComponent(resolveAgent(agent, 'cli'))}/ack`, { ids });
    return out(asJson ? JSON.stringify(r) : `Acknowledged ${r.acked} message(s).`);
  }
  if (cmd === 'wait') {
    const sec = Number(f.timeout || 30);
    const r = await apiJson(base, `/v1/wait/${encodeURIComponent(resolveAgent(agent, 'cli'))}${qs({ after_id: f.after || 0, thread_id: f.thread, timeout_sec: sec, limit: f.limit || 20 })}`, {
      signal: AbortSignal.timeout((Math.min(sec, 60) + 15) * 1000),
    });
    out(asJson ? JSON.stringify(r) : r.messages.length ? r.messages.map(fmtMsg).join('\n---\n') : (r.timed_out ? 'Timed out.' : 'No messages.'));
    if (f.once && r.timed_out) throw new CliErr('wait timed out', 124);
    return;
  }
  if (cmd === 'watch') {
    for await (const m of sseMessages(base, agent || undefined, f.after !== undefined ? Number(f.after) : undefined)) out(JSON.stringify(m));
    return;
  }
  if (cmd === 'artifact') {
    const sub = pos[1];
    if (sub === 'put') {
      const by = resolveAgent(agent, 'cli');
      if (!f.name) throw new CliErr('--name is required', 2);
      if ([f.content !== undefined, Boolean(f.file), Boolean(f.stdin)].filter(Boolean).length !== 1) throw new CliErr('specify one of --content, --file, or --stdin', 2);
      let content, encoding = 'utf8';
      if (f.content !== undefined) content = String(f.content);
      else {
        const raw = f.file ? readFileSync(String(f.file)) : await readStdin();
        try { content = new TextDecoder('utf-8', { fatal: true }).decode(raw); }
        catch { content = raw.toString('base64'); encoding = 'base64'; }
      }
      const m = await postJson(base, '/v1/artifacts', {
        name: String(f.name), mime_type: String(f.mime || 'text/plain'), created_by: by,
        thread_id: f.thread ? String(f.thread) : null, message_id: f['message-id'] ? Number(f['message-id']) : null,
        content, encoding,
      });
      return out(asJson ? JSON.stringify(m) : `Artifact #${m.id} '${m.name}' (${m.size_bytes} bytes)`);
    }
    if (sub === 'get') {
      const id = Number(pos[2]);
      if (!Number.isInteger(id)) throw new CliErr('artifact ID required', 2);
      if (f.out || f.raw) {
        const buf = Buffer.from(await (await api(base, `/v1/artifacts/${id}?raw=true`)).arrayBuffer());
        if (f.out) { writeFileSync(String(f.out), buf); if (!asJson) out(`Wrote artifact #${id} to ${f.out}`); }
        else process.stdout.write(buf);
      } else {
        const d = await apiJson(base, `/v1/artifacts/${id}`);
        out(asJson ? JSON.stringify(d) : d.content);
      }
      return;
    }
    if (sub === 'list') {
      const r = await apiJson(base, `/v1/artifacts${qs({ thread_id: f.thread, created_by: f['created-by'], limit: f.limit || 50 })}`);
      return out(asJson ? JSON.stringify(r) : r.artifacts.length ? r.artifacts.map((a) => `#${a.id}\t${a.name}\t${a.mime_type}\t${a.size_bytes}B\t${a.created_by}`).join('\n') : 'No artifacts.');
    }
    throw new CliErr(`unknown artifact subcommand '${sub || ''}'`, 2);
  }
  throw new CliErr(`unknown command '${cmd}'`, 2);
}

main().catch((e) => { err(`error: ${e.message || e}`); process.exit(e instanceof CliErr ? e.code : 1); });
