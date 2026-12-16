import express from 'express';
import makeWASocket, {
  Browsers,
  DisconnectReason,
  fetchLatestBaileysVersion,
  useMultiFileAuthState,
} from '@whiskeysockets/baileys';
import qrcodeImage from 'qrcode';
import pino from 'pino';
import path from 'path';
import fs from 'fs';
import { fileURLToPath } from 'url';
import dotenv from 'dotenv';

dotenv.config();

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.PORT ? parseInt(process.env.PORT, 10) : 4000;
const DATA_DIR = process.env.WHATSAPP_DATA_DIR || path.join(__dirname, '.wa_auth');
const BACKEND_WEBHOOK_URL =
  process.env.BACKEND_WEBHOOK_URL || 'http://api:8000/webhook/whatsapp';
const WHATSAPP_WEBHOOK_SECRET =
  process.env.WHATSAPP_WEBHOOK_SECRET || 'bd-agent-wa-secret';

app.use(express.json({ limit: '15mb' }));

let sock = null;
let isReady = false;
let connectionState = 'disconnected';
let latestQrDataUrl = null;
let lastError = null;
let connectedPhone = null;
let reconnectTimer = null;
let startGeneration = 0;

// Loop guard: track message IDs sent by this bot so self-chat upserts ignore them
const sentMessageIds = new Set();
function rememberSentId(id) {
  if (!id) return;
  sentMessageIds.add(id);
  if (sentMessageIds.size > 500) {
    const first = sentMessageIds.values().next().value;
    if (first) sentMessageIds.delete(first);
  }
}

function normalizePhone(raw) {
  if (!raw) return null;
  let cleaned = String(raw).split('@')[0].split(':')[0].replace(/\D/g, '');
  if (cleaned.length === 10) cleaned = '91' + cleaned;
  if (cleaned.length < 10 || cleaned.length > 15) return null;
  return cleaned;
}

function extractText(msg) {
  const m = msg?.message;
  if (!m) return '';
  if (m.conversation) return m.conversation;
  if (m.extendedTextMessage?.text) return m.extendedTextMessage.text;
  if (m.imageMessage?.caption) return m.imageMessage.caption;
  if (m.videoMessage?.caption) return m.videoMessage.caption;
  if (m.ephemeralMessage?.message) return extractText({ message: m.ephemeralMessage.message });
  if (m.viewOnceMessage?.message) return extractText({ message: m.viewOnceMessage.message });
  return '';
}

function clearAuthDir() {
  try {
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
    fs.mkdirSync(DATA_DIR, { recursive: true });
  } catch (err) {
    console.error('Failed clearing WA auth dir:', err.message);
  }
}

async function forwardCommand(payload) {
  try {
    const resp = await fetch(BACKEND_WEBHOOK_URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-WhatsApp-Secret': WHATSAPP_WEBHOOK_SECRET,
      },
      body: JSON.stringify(payload),
    });
    if (!resp.ok) {
      console.warn('Backend webhook HTTP', resp.status, await resp.text());
    }
  } catch (err) {
    console.error('Error forwarding WA command to backend:', err.message);
  }
}

async function startClient() {
  const myGen = ++startGeneration;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  if (sock) {
    try {
      sock.ev.removeAllListeners();
      sock.end(undefined);
    } catch (_) {}
    sock = null;
  }

  fs.mkdirSync(DATA_DIR, { recursive: true });
  isReady = false;
  connectionState = 'initializing';
  latestQrDataUrl = null;
  connectedPhone = null;

  try {
    const { state, saveCreds } = await useMultiFileAuthState(DATA_DIR);
    let version;
    try {
      const latest = await fetchLatestBaileysVersion();
      version = latest.version;
    } catch (verErr) {
      console.warn('Using default WA version:', verErr.message);
    }

    if (myGen !== startGeneration) return;

    const currentSock = makeWASocket({
      ...(version ? { version } : {}),
      auth: state,
      logger: pino({ level: 'silent' }),
      browser: Browsers.macOS('Chrome'),
      syncFullHistory: false,
      markOnlineOnConnect: false,
      connectTimeoutMs: 60000,
    });
    sock = currentSock;

    currentSock.ev.on('creds.update', saveCreds);

    currentSock.ev.on('connection.update', async (update) => {
      if (myGen !== startGeneration) return;
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        connectionState = 'qr_ready';
        isReady = false;
        lastError = null;
        try {
          latestQrDataUrl = await qrcodeImage.toDataURL(qr, {
            scale: 8,
            margin: 2,
            color: { dark: '#000000', light: '#FFFFFF' },
          });
        } catch (err) {
          lastError = `QR error: ${err.message}`;
        }
      }

      if (connection === 'open') {
        connectionState = 'connected';
        isReady = true;
        latestQrDataUrl = null;
        lastError = null;
        connectedPhone = normalizePhone(currentSock.user?.id || '');
        console.log('LinkedIn Automation WhatsApp Bot connected as:', connectedPhone || 'linked');
      } else if (connection === 'close') {
        isReady = false;
        connectedPhone = null;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const reasonText = lastDisconnect?.error?.message || 'Connection closed';
        console.warn('WA connection closed:', statusCode, reasonText);

        if (statusCode === DisconnectReason.loggedOut) {
          connectionState = 'logged_out';
          lastError = 'Logged out from phone. Generating fresh QR...';
          clearAuthDir();
          reconnectTimer = setTimeout(startClient, 2000);
        } else if (statusCode === DisconnectReason.restartRequired) {
          connectionState = 'restarting';
          lastError = null;
          reconnectTimer = setTimeout(startClient, 1000);
        } else {
          connectionState = 'disconnected';
          lastError = `${reasonText} (code ${statusCode || 'unknown'})`;
          reconnectTimer = setTimeout(startClient, 4000);
        }
      }
    });

    currentSock.ev.on('messages.upsert', async ({ messages, type }) => {
      if (myGen !== startGeneration) return;
      if (type !== 'notify') return;

      const ownPhone = normalizePhone(currentSock.user?.id || '');
      const ownLid = currentSock.user?.lid
        ? String(currentSock.user.lid).split('@')[0].split(':')[0].replace(/\D/g, '')
        : '';
      const ownIds = new Set([ownPhone, ownLid].filter(Boolean));

      for (const msg of messages || []) {
        const msgId = msg?.key?.id;
        if (!msgId || sentMessageIds.has(msgId)) continue;

        const remoteJid = msg?.key?.remoteJid || '';
        if (!remoteJid || remoteJid.endsWith('@g.us') || remoteJid === 'status@broadcast') {
          continue;
        }

        const text = extractText(msg).trim();
        if (!text) continue;

        const fromMe = Boolean(msg?.key?.fromMe);
        const rawDigits = String(msg?.key?.participant || remoteJid).split('@')[0].split(':')[0].replace(/\D/g, '');
        const altDigits = msg?.key?.remoteJidAlt
          ? String(msg.key.remoteJidAlt).split('@')[0].split(':')[0].replace(/\D/g, '')
          : '';
        const chatPhone = normalizePhone(msg?.key?.remoteJidAlt || msg?.key?.participant || remoteJid) || rawDigits;
        if (!chatPhone) continue;

        if (fromMe) {
          // Self-chat ("Message Yourself", supports both phone JID and @lid): require command prefix or keyword
          const isSelf = ownIds.has(rawDigits) || ownIds.has(chatPhone) || (altDigits && ownIds.has(altDigits));
          if (!isSelf) continue;
          const isExplicitCmd =
            text.startsWith('/') ||
            text.startsWith('!') ||
            /^(?:approve|edit|regen|cancel|post|find|contacts|status|pause|resume|help)\b/i.test(text);
          if (!isExplicitCmd) continue;
        }

        await forwardCommand({
          sender_phone: fromMe ? (ownPhone || chatPhone) : chatPhone,
          remote_jid: remoteJid,
          text,
          from_me: fromMe,
        });
      }
    });
  } catch (err) {
    lastError = err.message;
    connectionState = 'error';
    console.error('WA startClient error:', err.message);
    reconnectTimer = setTimeout(startClient, 5000);
  }
}

function ensureStarted() {
  if (!sock && connectionState === 'disconnected') {
    startClient();
  }
}

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', ready: isReady, state: connectionState });
});

app.get('/status', (_req, res) => {
  ensureStarted();
  res.json({
    status: connectionState,
    ready: isReady,
    has_qr: Boolean(latestQrDataUrl),
    connected_phone: connectedPhone,
    error: lastError,
  });
});

app.get('/qr', (_req, res) => {
  ensureStarted();
  res.json({
    ready: isReady,
    status: connectionState,
    qr_data_url: latestQrDataUrl,
    connected_phone: connectedPhone,
    error: lastError,
  });
});

app.post('/pairing-code', async (req, res) => {
  ensureStarted();
  if (isReady) {
    return res.status(400).json({ success: false, error: 'WhatsApp is already connected.' });
  }
  const phone = normalizePhone(req.body?.phone);
  if (!phone) {
    return res.status(400).json({ success: false, error: 'Enter a valid phone number with country code (e.g. 919876543210).' });
  }
  if (!sock) {
    return res.status(503).json({ success: false, error: 'WhatsApp is initializing, try again in 3s.' });
  }
  try {
    const code = await sock.requestPairingCode(phone);
    res.json({ success: true, pairing_code: code, phone });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post('/reset', (_req, res) => {
  clearAuthDir();
  lastError = null;
  startClient();
  res.json({ success: true, message: 'WhatsApp session cleared, generating fresh QR...' });
});

app.post('/send', async (req, res) => {
  if (!isReady || !sock) {
    return res.status(503).json({ success: false, error: 'WhatsApp Bot is not connected yet.' });
  }
  const { phone, jid: rawJid, message, imageBase64, imageMime } = req.body || {};
  if ((!phone && !rawJid) || (!message && !imageBase64)) {
    return res.status(400).json({ success: false, error: 'phone/jid and message or imageBase64 are required.' });
  }
  let targetJid = rawJid;
  if (!targetJid) {
    const norm = normalizePhone(phone);
    if (!norm) return res.status(400).json({ success: false, error: 'Invalid phone number.' });
    targetJid = `${norm}@s.whatsapp.net`;
  }
  try {
    let payload;
    if (imageBase64) {
      payload = {
        image: Buffer.from(String(imageBase64), 'base64'),
        mimetype: imageMime || 'image/png',
        caption: String(message || ''),
      };
    } else {
      payload = { text: String(message) };
    }
    const sent = await sock.sendMessage(targetJid, payload);
    rememberSentId(sent?.key?.id);
    res.json({ success: true, id: sent?.key?.id || null });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.listen(PORT, '0.0.0.0', () => {
  console.log(`BD Agent WhatsApp Bot service listening on port ${PORT}`);
  if (fs.existsSync(path.join(DATA_DIR, 'creds.json'))) {
    console.log('Restoring existing LinkedIn Automation WhatsApp Bot session...');
    startClient();
  }
});

