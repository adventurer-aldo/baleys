// WhatsApp Data Tunnel - Server Side
// Runs on the remote machine (desktop) that has real internet access.
//
// Handles two kinds of traffic from the client, over the same WhatsApp chat:
//  - REQ/RES: one-shot request/response for plain http:// traffic.
//  - OPN/OPK/OPE/TUN/FIN: a raw byte-stream tunnel for CONNECT (https://) —
//    opens a real TCP socket to the target and relays bytes opaquely in both
//    directions. We never see decrypted TLS; we're just a dumb relay.

import { makeWASocket, useMultiFileAuthState, fetchLatestBaileysVersion } from '@whiskeysockets/baileys';
import fetch from 'node-fetch';
import net from 'net';
import { createServer } from 'http';
import QRCode from 'qrcode';
import pino from 'pino';
import Redis from 'ioredis';
import { useRedisAuthState } from './redisAuthState.js';

// ============ CONFIGURATION ============
const CLIENT_PHONE = '258876777755'; // the ONLY phone number this server will act on — your laptop's number
// onWhatsApp(CLIENT_PHONE) doesn't reliably report this account's LID every
// time it's queried (seen returning it once, then omitting it on a later
// connect) — but incoming messages from this account do arrive tagged with
// it. Pinned here from direct observation as a fallback alongside whatever
// onWhatsApp resolves dynamically at connect time.
const CLIENT_KNOWN_LID = '245032313462951@lid';
const CHUNK_SIZE = 3000;
const CHUNK_DELAY_MS = 150;
// Must match client.js exactly.
const AUTH_TOKEN = 'vanzieks';
// Basic guardrail: only allow tunnels to port 443 (HTTPS) unless you extend this.
const ALLOWED_TUNNEL_PORTS = new Set([443]);
// This server does its real work over WhatsApp, not HTTP — this port is just a
// small status/health endpoint. Several hosting platforms (Render, Railway,
// Replit, etc.) expect a process to have SOME open port to consider it "live";
// this satisfies that and also gives you a way to check the server is up from
// outside. PORT env var wins if the platform sets one for you.
const STATUS_PORT = process.env.PORT || 3000;
// Where the linked WhatsApp session (the thing that lets you skip re-scanning
// the QR) gets saved. If REDIS_URL is set, the session is stored in Redis —
// this is the path for Render's free tier, which has no persistent disk and
// wipes local files on every deploy. Point it at a free Upstash Redis
// instance (upstash.com — no card required, free tier persists to disk).
// If REDIS_URL is unset, falls back to a local folder, which is fine for
// testing on your own machine but will NOT survive a Render redeploy.
const REDIS_URL = process.env.REDIS_URL || null;
const AUTH_DIR = process.env.AUTH_DIR || './baileys_auth_server';
const redisClient = REDIS_URL ? new Redis(REDIS_URL) : null;
if (redisClient) {
    redisClient.on('error', (e) => console.error('Redis error:', e.message));
}

// ============ STATE ============
const requestChunks = new Map(); // id -> { chunks: [], total, lastSeen }  (REQ/RES)
const tunnels = new Map();       // id -> tunnel state                    (CONNECT)

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Some WhatsApp accounts are addressed by LID (Linked ID) rather than the
// classic phone-number JID (@s.whatsapp.net) — sending to the wrong form
// gets silently rejected. Resolved once at connect time via onWhatsApp(),
// instead of hardcoded.
let clientSendJid = null;       // JID we actually send TO (prefers lid)
let clientMatchJids = new Set(); // JID forms we accept incoming messages FROM

// Mirrors client.js's readiness guard: don't let a send fire while the
// socket is reconnecting or before the client's JID has been resolved.
let waReady = false;
let waReadyWaiters = [];

function setReady(isReady) {
    waReady = isReady;
    if (isReady) {
        waReadyWaiters.forEach((r) => r());
        waReadyWaiters = [];
    }
}

function waitUntilReady(timeoutMs = 20000) {
    if (waReady) return Promise.resolve();
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            waReadyWaiters = waReadyWaiters.filter((r) => r !== onReady);
            reject(new Error('WhatsApp socket not ready (still reconnecting)'));
        }, timeoutMs);
        const onReady = () => { clearTimeout(timer); resolve(); };
        waReadyWaiters.push(onReady);
    });
}

function extractText(msg) {
    const m = msg?.message;
    if (!m) return null;
    if (m.conversation) return m.conversation;
    if (m.extendedTextMessage?.text) return m.extendedTextMessage.text;
    if (m.ephemeralMessage?.message) return extractText({ message: m.ephemeralMessage.message });
    if (m.viewOnceMessage?.message) return extractText({ message: m.viewOnceMessage.message });
    if (m.viewOnceMessageV2?.message) return extractText({ message: m.viewOnceMessageV2.message });
    return null;
}

setInterval(() => {
    const cutoff = Date.now() - 120000;
    for (const [id, entry] of requestChunks) {
        if (entry.lastSeen < cutoff) requestChunks.delete(id);
    }
}, 30000);

// ============ WHATSAPP ============
let socket = null;
let waConnected = false;
let waLastEvent = 'starting';
let latestQrDataUrl = null; // data: URL of the QR as a PNG, for the browser page
let qrGeneratedAt = null;   // Date.now() of the current QR, so the page can show its age

// A fresh WhatsApp QR is generally only valid for something like 20-60 seconds.
// Baileys rotates it a few times on its own, but eventually gives up and closes
// the connection if nothing scans it in time — at which point nothing was
// restarting the handshake, so the page was left showing a dead QR forever.
// This wraps the whole connect flow so it can call itself again on a non-logout
// close and hand you a brand new, scannable QR.
async function connectToWhatsApp() {
    const { state, saveCreds } = redisClient
        ? await useRedisAuthState(redisClient)
        : await useMultiFileAuthState(AUTH_DIR);
    const { version } = await fetchLatestBaileysVersion();

    socket = makeWASocket({
        auth: state,
        version,
        logger: pino({ level: 'silent' }),
        keepAliveIntervalMs: 10000, // was 60000 — too infrequent; connection was being torn down roughly every 61s
    });

    socket.ev.on('creds.update', saveCreds);

    socket.ev.on('connection.update', async (update) => {
        const { connection, qr, lastDisconnect } = update;
        if (qr) {
            waLastEvent = 'awaiting-qr-scan';
            console.log('QR code ready — open the status page in your browser to scan it.');
            QRCode.toDataURL(qr, { width: 320, margin: 2 })
                .then((url) => { latestQrDataUrl = url; qrGeneratedAt = Date.now(); })
                .catch((e) => console.error('Failed to render QR code:', e));
        }
        if (connection === 'close') {
            setReady(false); // do this first and unconditionally, before anything else
            waConnected = false;
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            console.log('Server connection closed, status:', statusCode);
            console.log('Full disconnect error:', lastDisconnect?.error);
            // Drop the old QR immediately rather than let the page show a dead
            // one with nothing telling you it's expired.
            latestQrDataUrl = null;
            qrGeneratedAt = null;
            if (statusCode === 401) {
                const wipeHint = redisClient
                    ? 'clear the "baileys:*" keys in Redis'
                    : `delete ${AUTH_DIR}`;
                waLastEvent = `logged-out — ${wipeHint} and restart the process`;
                console.log(`Logged out — ${wipeHint} and restart to re-link.`);
            } else {
                waLastEvent = 'reconnecting…';
                setTimeout(connectToWhatsApp, 3000);
            }
        }
        if (connection === 'open') {
            try {
                const [result] = await socket.onWhatsApp(CLIENT_PHONE);
                if (!result?.exists) {
                    waLastEvent = `client number ${CLIENT_PHONE} not found on WhatsApp — check CLIENT_PHONE`;
                    console.error(waLastEvent);
                    return; // stay not-ready until this is fixed
                }
                clientSendJid = result.lid || CLIENT_KNOWN_LID || result.jid; // prefer freshly-resolved lid, then the pinned fallback
                clientMatchJids = new Set([result.jid, result.lid, CLIENT_KNOWN_LID].filter(Boolean));
                console.log(`Resolved client JID: sending to ${clientSendJid}`);

                waConnected = true;
                waLastEvent = 'connected';
                latestQrDataUrl = null; // no longer needed once logged in
                qrGeneratedAt = null;
                setReady(true);
                console.log('Server WhatsApp connected!');
            } catch (e) {
                console.error('Failed to resolve client JID:', e);
            }
        }
    });

    socket.ev.on('messages.upsert', async ({ messages, type }) => {
        if (type !== 'notify') return;

        for (const msg of messages) {
            // TEMP DIAGNOSTIC — remove once things work
            console.log('Incoming msg:', {
                fromMe: msg.key.fromMe,
                remoteJid: msg.key.remoteJid,
                matchesClient: clientMatchJids.has(msg.key.remoteJid),
                clientMatchJids: [...clientMatchJids],
            });

            if (msg.key.fromMe) continue;
            // Security: only ever act on your own client's number. Without this,
            // anyone who learns this server's WhatsApp number could use your
            // desktop as an open internet relay.
            if (!clientMatchJids.has(msg.key.remoteJid)) continue;

            const text = extractText(msg);
            if (!text) {
                console.log('No extractable text from message, skipping.');
                continue;
            }
            console.log('Dispatching message, prefix:', text.slice(0, 4));

            try {
                if (text.startsWith('REQ:')) {
                    await handleReqChunk(text);
                } else if (text.startsWith('OPN:')) {
                    await handleOpen(text);
                } else if (text.startsWith('TUN:')) {
                    handleTunnelData(text);
                } else if (text.startsWith('FIN:')) {
                    handleTunnelFin(text);
                }
            } catch (e) {
                console.error('Error processing message:', e);
            }
        }
    });
}

function renderStatusPage() {
    const qrAgeSec = qrGeneratedAt ? Math.floor((Date.now() - qrGeneratedAt) / 1000) : null;
    const bodyInner = waConnected
        ? `<h1>&#9989; Connected</h1><p>WhatsApp is linked and the tunnel server is running.</p>`
        : latestQrDataUrl
            ? `<h1>Scan this QR code with WhatsApp</h1>
               <img src="${latestQrDataUrl}" alt="WhatsApp QR code" width="320" height="320" />
               <p>On your phone: WhatsApp &rarr; Linked Devices &rarr; Link a Device</p>
               <p class="meta">Generated ${qrAgeSec}s ago${qrAgeSec > 40 ? ' &mdash; about to expire, a new one is coming' : ''}</p>`
            : `<h1>Waiting for QR code&hellip;</h1><p>${waLastEvent === 'reconnecting…' ? 'Previous QR expired, reconnecting for a new one' : 'This page refreshes automatically every few seconds.'}</p>`;

    return `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8" />
<title>WhatsApp Tunnel - Server Status</title>
<meta http-equiv="refresh" content="3" />
<style>
  body { font-family: system-ui, sans-serif; background:#111; color:#eee; display:flex; flex-direction:column;
         align-items:center; justify-content:center; min-height:100vh; margin:0; text-align:center; padding:2rem; }
  img { background:#fff; padding:16px; border-radius:12px; }
  .meta { opacity:0.6; margin-top:2rem; font-size:0.9rem; }
</style>
</head>
<body>
  ${bodyInner}
  <p class="meta">Active tunnels: ${tunnels.size} &middot; Uptime: ${Math.floor(process.uptime())}s</p>
</body>
</html>`;
}

// Status page (human-readable, with the QR image) at "/", plain JSON at "/status.json".
function startStatusServer() {
    const httpServer = createServer((req, res) => {
        if (req.url && req.url.startsWith('/status.json')) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({
                status: 'ok',
                whatsappConnected: waConnected,
                whatsappState: waLastEvent,
                authBackend: redisClient ? 'redis' : 'local-filesystem',
                activeTunnels: tunnels.size,
                pendingIncompleteRequests: requestChunks.size,
                uptimeSeconds: Math.floor(process.uptime()),
            }));
            return;
        }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(renderStatusPage());
    });
    httpServer.listen(STATUS_PORT, () => {
        console.log(`Status page: http://localhost:${STATUS_PORT}  (JSON at /status.json)`);
    });
}
startStatusServer();

async function sendToClient(text) {
    await waitUntilReady();
    await socket.sendMessage(clientSendJid, { text });
}

async function sendChunked(prefix, id, str) {
    const chunks = [];
    for (let i = 0; i < str.length; i += CHUNK_SIZE) chunks.push(str.slice(i, i + CHUNK_SIZE));
    if (chunks.length === 0) chunks.push('');
    for (let i = 0; i < chunks.length; i++) {
        await sendToClient(`${prefix}:${id}:${i}/${chunks.length}:${chunks[i]}`);
        if (i < chunks.length - 1) await sleep(CHUNK_DELAY_MS);
    }
}

// ============ REQ/RES (plain HTTP) ============
async function handleReqChunk(text) {
    const parts = text.split(':');
    if (parts.length < 4) {
        console.log('REQ chunk malformed (too few parts):', text.slice(0, 50));
        return;
    }
    const id = parts[1];
    const [seqStr, totalStr] = parts[2].split('/');
    const seq = parseInt(seqStr, 10);
    const total = parseInt(totalStr, 10);
    const chunkData = parts.slice(3).join(':');

    if (!requestChunks.has(id)) {
        requestChunks.set(id, { chunks: new Array(total), total, lastSeen: Date.now() });
    }
    const entry = requestChunks.get(id);
    entry.chunks[seq] = chunkData;
    entry.lastSeen = Date.now();
    const haveCount = entry.chunks.filter((c) => c !== undefined).length;
    console.log(`REQ chunk ${id}: have ${haveCount}/${entry.total} (just received seq ${seq})`);
    if (!entry.chunks.every((c) => c !== undefined)) return;
    requestChunks.delete(id);

    const fullEncoded = entry.chunks.join('');
    const decoded = Buffer.from(fullEncoded, 'base64').toString('utf-8');
    const request = JSON.parse(decoded);

    console.log(`Received request ${request.id} for ${request.url}`);
    if (request.token !== AUTH_TOKEN) {
        console.warn(`Rejected request ${request.id}: bad auth token`);
        return;
    }

    let responseData;
    try {
        const headers = Object.fromEntries(
            Object.entries(request.headers || {}).filter(
                ([k]) => !['host', 'connection', 'content-length'].includes(k.toLowerCase())
            )
        );
        const fetchOpts = { method: request.method, headers };
        if (request.bodyBase64) fetchOpts.body = Buffer.from(request.bodyBase64, 'base64');

        const response = await fetch(request.url, fetchOpts);
        const bodyBuf = Buffer.from(await response.arrayBuffer());
        responseData = {
            status: response.status,
            headers: Object.fromEntries(response.headers.entries()),
            bodyBase64: bodyBuf.toString('base64'),
        };
    } catch (e) {
        console.error(`Error fetching ${request.url}:`, e);
        responseData = {
            status: 502,
            headers: { 'content-type': 'text/plain' },
            bodyBase64: Buffer.from(`Fetch error: ${e.message}`, 'utf-8').toString('base64'),
        };
    }

    const encoded = Buffer.from(JSON.stringify(responseData), 'utf-8').toString('base64');
    await sendChunked('RES', request.id, encoded);
    console.log(`Sent response for ${request.id}`);
}

// ============ CONNECT tunnel ============
function newTunnelState(onData, onClose) {
    return {
        sendSeq: 0,
        nextRecvSeq: 0,
        recvBuffer: new Map(),
        onData,
        onClose,
        sending: Promise.resolve(),
    };
}

function queueSend(tunnel, fn) {
    tunnel.sending = tunnel.sending.then(fn, fn);
    return tunnel.sending;
}

async function tunnelSendData(id, tunnel, buf) {
    const b64 = buf.toString('base64');
    const pieces = [];
    for (let i = 0; i < b64.length; i += CHUNK_SIZE) pieces.push(b64.slice(i, i + CHUNK_SIZE));
    for (const piece of pieces) {
        const seq = tunnel.sendSeq++;
        await queueSend(tunnel, () => sendToClient(`TUN:${id}:${seq}:${piece}`));
        await sleep(CHUNK_DELAY_MS);
    }
}

function deliverInOrder(tunnel, seq, chunkB64) {
    tunnel.recvBuffer.set(seq, chunkB64);
    while (tunnel.recvBuffer.has(tunnel.nextRecvSeq)) {
        const data = tunnel.recvBuffer.get(tunnel.nextRecvSeq);
        tunnel.recvBuffer.delete(tunnel.nextRecvSeq);
        tunnel.nextRecvSeq++;
        tunnel.onData(Buffer.from(data, 'base64'));
    }
}

async function handleOpen(text) {
    // OPN:<id>:<host>:<port>
    const parts = text.split(':');
    const id = parts[1];
    const host = parts[2];
    const port = parseInt(parts[3], 10);

    if (!ALLOWED_TUNNEL_PORTS.has(port)) {
        await sendToClient(`OPE:${id}:port ${port} not allowed`);
        return;
    }

    const target = net.connect(port, host);
    target.setTimeout(10000); // fail fast instead of hanging until the client's own 30s timeout
    const tunnel = newTunnelState(
        (buf) => target.write(buf),
        () => target.destroy()
    );

    target.on('connect', async () => {
        tunnels.set(id, tunnel);
        await sendToClient(`OPK:${id}`);
    });
    target.on('timeout', () => {
        console.log(`Connect to ${host}:${port} timed out after 10s`);
        target.destroy(new Error(`connect to ${host}:${port} timed out`));
    });
    target.on('data', (chunk) => { tunnelSendData(id, tunnel, chunk).catch(() => {}); });
    target.on('close', () => {
        if (tunnels.has(id)) { tunnels.delete(id); sendToClient(`FIN:${id}`).catch(() => {}); }
    });
    target.on('error', async (e) => {
        if (!tunnels.has(id)) {
            // failed before ever connecting
            await sendToClient(`OPE:${id}:${e.message}`);
        } else {
            tunnels.delete(id);
            await sendToClient(`FIN:${id}`).catch(() => {});
        }
        target.destroy();
    });
}

function handleTunnelData(text) {
    const parts = text.split(':');
    if (parts.length < 4) return;
    const id = parts[1];
    const seq = parseInt(parts[2], 10);
    const chunkB64 = parts.slice(3).join(':');
    const tunnel = tunnels.get(id);
    if (!tunnel) return;
    deliverInOrder(tunnel, seq, chunkB64);
}

function handleTunnelFin(text) {
    const id = text.split(':')[1];
    const tunnel = tunnels.get(id);
    if (!tunnel) return;
    tunnels.delete(id);
    tunnel.onClose();
}

// ============ CRASH GUARDS ============
// Mirrors client.js: a single corrupted/undecryptable message (and Baileys'
// own internal retry-request for it) can throw from deep inside the library.
// Log it and keep running rather than take the whole server down.
process.on('unhandledRejection', (e) => console.error('Unhandled rejection (continuing):', e));
process.on('uncaughtException', (e) => console.error('Uncaught exception (continuing):', e));

// ============ START ============
connectToWhatsApp();