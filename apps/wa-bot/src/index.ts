import Fastify from "fastify";
import path from "path";
import fs from "fs";
import QRCode from "qrcode";
import { Pool } from "pg";
import {
  makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
} from "@whiskeysockets/baileys";
import { Boom } from "@hapi/boom";
import pino from "pino";

const logger = pino({ level: process.env.LOG_LEVEL || "info" });

type ConnectionStatus = "disconnected" | "qr_ready" | "pairing_code" | "connecting" | "connected";

type AppConfig = {
  ownerFirstName: string;
  ownerLastName: string;
  businessName: string;
  businessDescription: string;
  businessServices: string;
  businessDoc: string;
  businessHours: string;
  businessTimezone: string;
  businessOpenTime: string;
  businessCloseTime: string;
  businessAddress: string;
  businessWebsite: string;
  businessPhone: string;
  autoReplyLanguage: string;
};

const defaultConfig: AppConfig = {
  ownerFirstName: "",
  ownerLastName: "",
  businessName: "",
  businessDescription: "",
  businessServices: "",
  businessDoc: "",
  businessHours: "",
  businessTimezone: "Europe/Paris",
  businessOpenTime: "09:00",
  businessCloseTime: "18:00",
  businessAddress: "",
  businessWebsite: "",
  businessPhone: "",
  autoReplyLanguage: "fr",
};

let sock: any = null;
let currentStatus: ConnectionStatus = "disconnected";
let lastQrDataUrl: string | null = null;
let lastPairingCode: string | null = null;
let lastDisconnectReason: string | null = null;

const DATA_DIR = process.env.DATA_DIR || "/data";
const SESSIONS_DIR = process.env.SESSIONS_DIR || path.join(DATA_DIR, "sessions");
const CONFIG_PATH = process.env.CONFIG_PATH || path.join(DATA_DIR, "config.json");
function getSessionPath() {
  return path.join(SESSIONS_DIR, activeAccountId);
}

function loadConfig(): AppConfig {
  try {
    if (fs.existsSync(CONFIG_PATH)) {
      const raw = fs.readFileSync(CONFIG_PATH, "utf-8");
      return { ...defaultConfig, ...JSON.parse(raw) };
    }
  } catch (e) {
    logger.warn(e, "failed to load config, using defaults");
  }
  return { ...defaultConfig };
}

function saveConfig(cfg: AppConfig) {
  fs.mkdirSync(path.dirname(CONFIG_PATH), { recursive: true });
  fs.writeFileSync(CONFIG_PATH, JSON.stringify(cfg, null, 2), "utf-8");
}

let config: AppConfig = loadConfig();
let activeAccountId = "default";

// --- Postgres (Neon) ---
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL?.includes("sslmode=require") ? { rejectUnauthorized: false } : undefined,
});

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS accounts (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL DEFAULT 'Compte',
      config JSONB NOT NULL DEFAULT '{}'::jsonb,
      created_at BIGINT NOT NULL
    );
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS messages (
      id SERIAL PRIMARY KEY,
      account_id TEXT,
      jid TEXT NOT NULL,
      direction TEXT NOT NULL,
      text TEXT NOT NULL,
      ts BIGINT NOT NULL
    );
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_messages_account_jid_ts ON messages(account_id, jid, ts DESC);`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS handoffs (
      account_id TEXT,
      jid TEXT NOT NULL,
      until_ts BIGINT NOT NULL,
      PRIMARY KEY (account_id, jid)
    );
  `);
  // ensure default account exists
  const r = await pool.query("SELECT id, config FROM accounts ORDER BY created_at ASC LIMIT 1");
  if (r.rows.length === 0) {
    await pool.query("INSERT INTO accounts (id, name, config, created_at) VALUES ($1,$2,$3,$4)", ["default", "Compte principal", JSON.stringify(config), Date.now()]);
    activeAccountId = "default";
  } else {
    activeAccountId = r.rows[0].id;
    config = { ...defaultConfig, ...(r.rows[0].config || {}) };
  }
  logger.info({ activeAccountId }, "Postgres tables ready, active account loaded");
}

async function cleanupOldMessages() {
  const cutoff = Date.now() - 12 * 60 * 60 * 1000;
  const res = await pool.query("DELETE FROM messages WHERE ts < $1", [cutoff]);
  if ((res.rowCount || 0) > 0) logger.info({ deleted: res.rowCount }, "cleaned old messages (>12h)");
}

async function saveMessage(accountId: string, jid: string, direction: string, text: string) {
  await pool.query("INSERT INTO messages (account_id, jid, direction, text, ts) VALUES ($1,$2,$3,$4,$5)", [accountId, jid, direction, text, Date.now()]);
  await cleanupOldMessages();
}

async function getLastMessages(accountId: string, jid: string, limit = 10): Promise<Array<{ direction: string; text: string; ts: number }>> {
  const res = await pool.query(
    "SELECT direction, text, ts FROM messages WHERE account_id = $1 AND jid = $2 ORDER BY ts DESC LIMIT $3",
    [accountId, jid, limit]
  );
  return res.rows.reverse();
}

async function setHandoff(accountId: string, jid: string, hours = 24) {
  const until = Date.now() + hours * 60 * 60 * 1000;
  await pool.query(
    "INSERT INTO handoffs (account_id, jid, until_ts) VALUES ($1,$2,$3) ON CONFLICT (account_id, jid) DO UPDATE SET until_ts = EXCLUDED.until_ts",
    [accountId, jid, until]
  );
  logger.info({ accountId, jid, until }, "handoff set");
}

async function isInHandoff(accountId: string, jid: string): Promise<boolean> {
  const res = await pool.query("SELECT until_ts FROM handoffs WHERE account_id = $1 AND jid = $2", [accountId, jid]);
  if (res.rows.length === 0) return false;
  const untilTs = Number(res.rows[0].until_ts);
  if (untilTs > Date.now()) return true;
  await pool.query("DELETE FROM handoffs WHERE account_id = $1 AND jid = $2", [accountId, jid]);
  return false;
}

setInterval(() => { cleanupOldMessages().catch(e => logger.error(e)); }, 10 * 60 * 1000);

function setStatus(s: ConnectionStatus) {
  currentStatus = s;
  logger.info({ status: s }, "connection status changed");
}

async function startSocket(mode: "qr" | "pairing", pairingPhone?: string) {
  if (sock) {
    try { sock.end(undefined); } catch {}
    sock = null;
  }

  const sp = getSessionPath();
  fs.mkdirSync(sp, { recursive: true });
  const { state, saveCreds } = await useMultiFileAuthState(sp);
  const { version } = await fetchLatestBaileysVersion();

  sock = makeWASocket({
    version,
    logger: pino({ level: "silent" }),
    printQRInTerminal: false,
    auth: state,
    browser: ["WA-Automation", "Chrome", "1.0.0"],
  });

  sock.ev.on("creds.update", saveCreds);

  sock.ev.on("connection.update", async (update: any) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      lastQrDataUrl = await QRCode.toDataURL(qr);
      lastPairingCode = null;
      setStatus("qr_ready");
    }

    if (connection === "close") {
      const err = lastDisconnect?.error as Boom | undefined;
      const code = err?.output?.statusCode;
      lastDisconnectReason = err?.message || `code:${code}`;
      logger.warn({ code, reason: lastDisconnectReason }, "connection closed");

      const shouldReconnect = code !== DisconnectReason.loggedOut;
      setStatus("disconnected");
      sock = null;

      if (shouldReconnect) {
        logger.info("reconnecting in 5s...");
        setTimeout(() => startSocket("qr").catch((e) => logger.error(e)), 5000);
      } else {
        logger.warn("logged out. Delete session data to re-pair.");
      }
    } else if (connection === "open") {
      lastQrDataUrl = null;
      lastPairingCode = null;
      lastDisconnectReason = null;
      setStatus("connected");
      logger.info("WhatsApp connected.");
    } else if (connection === "connecting") {
      setStatus("connecting");
    }
  });

  sock.ev.on("messages.upsert", async (upsert: any) => {
    if (upsert.type !== "notify") return;
    for (const msg of upsert.messages || []) {
      try {
        const from = msg.key?.remoteJid || "unknown";
        if (from === "status@broadcast") continue;
        const text =
          msg.message?.conversation ||
          msg.message?.extendedTextMessage?.text ||
          msg.message?.imageMessage?.caption ||
          "";
        if (msg.key?.fromMe) {
          if (text && text.trim().length > 0) await saveMessage(activeAccountId, from, "owner", text);
          continue;
        }
        await handleIncomingMessage(sock, msg, text);
      } catch (e) {
        logger.error(e, "error handling message");
      }
    }
  });

  if (mode === "pairing" && pairingPhone) {
    setStatus("pairing_code");
    setTimeout(async () => {
      try {
        const code = await sock.requestPairingCode(pairingPhone.replace(/[^0-9]/g, ""));
        lastPairingCode = code;
        lastQrDataUrl = null;
        setStatus("pairing_code");
        logger.info({ pairingPhoneMasked: pairingPhone.slice(-4) }, "pairing code generated");
      } catch (e) {
        logger.error(e, "failed to request pairing code");
      }
    }, 2000);
  }
}

async function generateAiReply(incomingText: string, from: string, accountId: string): Promise<string> {
  const history = await getLastMessages(accountId, from, 10);
  const historyText = history.map(h => {
    if (h.direction === "in") return `Client: ${h.text}`;
    if (h.direction === "bot") return `Assistant: ${h.text}`;
    return `Vous: ${h.text}`;
  }).join("\n");

  const bizName = config.businessName || "notre entreprise";
  const doc = config.businessDoc?.trim();
  const desc = config.businessDescription?.trim();
  const services = config.businessServices?.trim();
  const hours = config.businessHours?.trim();
  const addr = config.businessAddress?.trim();
  const web = config.businessWebsite?.trim();
  const phone = config.businessPhone?.trim();

  let systemContext = `Tu es l'assistant WhatsApp professionnel de ${bizName}. Détecte la langue du client et réponds dans la même langue. Sois clair et poli.`;
  if (doc) {
    systemContext += `\n\nInformations entreprise (source de vérité, utilise-la pour tarifs/services):\n${doc}`;
  } else {
    if (desc) systemContext += `\nPrésentation: ${desc}`;
    if (services) systemContext += `\nServices: ${services}`;
  }
  if (hours) systemContext += `\nDisponibilités: ${hours}`;
  if (addr) systemContext += `\nAdresse: ${addr}`;
  if (web) systemContext += `\nSite: ${web}`;
  if (phone) systemContext += `\nTéléphone: ${phone}`;
  systemContext += `\n\nContexte récent:\n${historyText || "(aucun)"}`;
  systemContext += `\nSi la conversation est déjà engagée (plusieurs échanges), n'ajoute pas de présentation longue des services à chaque fois : réponds directement. Si une question concerne des prix/tarifs présents dans les infos, donne-les.`;
  systemContext += `\nSi la personne demande une assistance dans nos domaines d'intervention : demande-lui de décrire son problème clairement, puis collecte les informations nécessaires (contexte, détails utiles, urgence, coordonnées si besoin) avant de proposer une suite (devis, prise de contact, rendez-vous).`;
  systemContext += `\nSi la personne veut un rendez-vous pour parler d'un projet : demande la date et l'heure souhaitées, le sujet/projet en bref et ses coordonnées si utiles. Tiens compte des horaires d'ouverture indiqués (si présents) et indique si le créneau semble compatible en général. Précise que la disponibilité est confirmée par l'équipe et que, en cas de plusieurs demandes sur le même créneau, les confirmations se font selon l'ordre de validation (propose des alternatives si besoin). Ne promets jamais un créneau définitif sans confirmation ; propose de prendre note de la demande et de revenir vers elle.`;
  systemContext += `\nSi la personne demande un stage/demande de stage : explique clairement la procédure. Demande-lui d'envoyer les documents suivants : acte de naissance, CV et CIP. Informe-la qu'un paiement de 15000 (montant à préciser selon la devise de l'entreprise si besoin) est requis. Indique qu'elle peut envoyer les documents directement sur WhatsApp ici, ou les déposer sur le site web de l'entreprise si un site est indiqué; si un site web est fourni, mentionne-le.`;
  systemContext += `\nSi tu ne peux pas aider ou si la demande est complexe, propose de contacter l'équipe ou d'écrire \"agent\" pour être mis en relation avec un humain.`;

  if (process.env.AI_API_KEY) {
    try {
      const model = process.env.AI_MODEL || "gemini-1.5-flash";
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${process.env.AI_API_KEY}`;
      const prompt = `${systemContext}\n\nMessage du client: ${incomingText}`;
      const resp = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          contents: [{ role: "user", parts: [{ text: prompt }] }],
        }),
      });
      if (!resp.ok) {
        const errText = await resp.text();
        logger.error({ status: resp.status, errText }, "Gemini API error");
      } else {
        const data = await resp.json() as any;
        const text = data?.candidates?.[0]?.content?.parts?.map((p: any) => p.text).join("")?.trim();
        if (text) return text;
        logger.warn({ data }, "Gemini response empty/unexpected");
      }
    } catch (e) {
      logger.error(e, "Gemini call failed");
    }
  }

  // Template fallback
  return (
    `Bonjour, merci de contacter ${bizName}.\n\n` +
    (doc ? `Je m'appuie sur nos informations (document entreprise).\n\n` : "") +
    `(Réponse auto - IA non disponible) Votre message: "${incomingText.slice(0, 300)}".`
  );
}

function isWithinBusinessHours(): boolean {
  try {
    const tz = config.businessTimezone || "Europe/Paris";
    const now = new Date();
    const fmt = new Intl.DateTimeFormat("fr-FR", {
      timeZone: tz,
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
      weekday: "short",
    });
    const parts = fmt.formatToParts(now);
    const hour = Number(parts.find(p => p.type === "hour")?.value || "0");
    const minute = Number(parts.find(p => p.type === "minute")?.value || "0");
    const wd = parts.find(p => p.type === "weekday")?.value || "";
    // Simple: Mon-Fri (lun-ven in fr). Sat/Sun closed by default.
    if (wd.toLowerCase().startsWith("sam") || wd.toLowerCase().startsWith("dim")) return false;
    const [oh, om] = (config.businessOpenTime || "09:00").split(":").map(Number);
    const [ch, cm] = (config.businessCloseTime || "18:00").split(":").map(Number);
    const cur = hour * 60 + minute;
    const open = (oh || 0) * 60 + (om || 0);
    const close = (ch || 0) * 60 + (cm || 0);
    return cur >= open && cur < close;
  } catch {
    return true; // if timezone error, don't block
  }
}

function isGreeting(text: string): boolean {
  const lower = text.trim().toLowerCase();
  const greetings = ["salut", "bonjour", "bonsoir", "coucou", "hello", "hey", "slt", "bjr", "bon joir", "bonne soirée"];
  return greetings.some(g => lower === g || lower.startsWith(g + " ") || lower.startsWith(g + ",") || lower.startsWith(g + "!"));
}

function isThanks(text: string): boolean {
  const lower = text.trim().toLowerCase();
  return ["merci", "thanks", "thank you", "merci beaucoup", "merci bien", "ok merci", "d'accord merci"].some(t => lower === t || lower.startsWith(t + " ") || lower.startsWith(t + "!") || lower.startsWith(t + "."));
}

function wantsHuman(text: string): boolean {
  const lower = text.trim().toLowerCase();
  const kws = ["agent", "humain", "human", "opérateur", "operateur", "parler a un humain", "parler à un humain", "service client", "quelqu'un en direct", "quelqu un en direct", "une personne"];
  return kws.some(k => lower.includes(k));
}

function buildGreetingReply(): string {
  const biz = config.businessName || "notre entreprise";
  let msg = `Bonjour et bienvenue chez ${biz}.\n\n`;
  if (config.businessServices?.trim()) {
    msg += `Nous proposons notamment : ${config.businessServices.trim()}\n\n`;
  } else if (config.businessDoc?.trim()) {
    const short = config.businessDoc.trim().slice(0, 400);
    msg += `Voici un aperçu de nos services : ${short}${config.businessDoc.length > 400 ? "…" : ""}\n\n`;
  } else if (config.businessDescription?.trim()) {
    msg += `${config.businessDescription.trim()}\n\n`;
  } else {
    msg += `Comment pouvons-nous vous aider aujourd’hui ?\n\n`;
  }
  if (config.businessHours?.trim()) msg += `Horaires : ${config.businessHours.trim()}\n`;
  if (config.businessPhone?.trim()) msg += `Contact : ${config.businessPhone.trim()}\n`;
  if (config.businessWebsite?.trim()) msg += `Site : ${config.businessWebsite.trim()}\n`;
  msg += `\nDites-nous ce que vous cherchez (service, prix, disponibilité…) et nous vous répondons rapidement.`;
  return msg;
}

async function handleIncomingMessage(sock: any, msg: any, text: string) {
  if (!text || text.trim().length === 0) return;

  const from = msg.key?.remoteJid || "unknown";
  const accId = activeAccountId;

  if (await isInHandoff(accId, from)) {
    await saveMessage(accId, from, "in", text);
    logger.info({ from }, "in handoff mode, skipping auto-reply");
    const reply = "Votre demande est en cours de traitement par un membre de l’équipe. Merci de patienter, nous vous répondrons bientôt.";
    await sock.sendMessage(from, { text: reply });
    await saveMessage(accId, from, "bot", reply);
    return;
  }

  const recent = await getLastMessages(accId, from, 1);
  if (recent.length > 0 && recent[0].direction === "owner") {
    const ageMs = Date.now() - recent[0].ts;
    if (ageMs < 30 * 60 * 1000) {
      logger.info({ from, ageMs }, "skipping auto-reply: you replied recently (handoff)");
      await saveMessage(accId, from, "in", text);
      return;
    }
  }

  if (wantsHuman(text)) {
    await saveMessage(accId, from, "in", text);
    await setHandoff(accId, from, 24);
    logger.info({ from }, "human transfer requested");
    if (process.env.HANDOFF_WEBHOOK_URL) {
      fetch(process.env.HANDOFF_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ from, text, ts: Date.now(), reason: "human_requested", accountId: accId }),
      }).catch((e) => logger.warn(e, "handoff webhook failed"));
    }
    const reply = "D’accord, je transfère votre demande à un membre de l’équipe. Vous serez contacté(e) rapidement.";
    await sock.sendMessage(from, { text: reply });
    await saveMessage(accId, from, "bot", reply);
    return;
  }

  await saveMessage(accId, from, "in", text);
  logger.info({ from, textPreview: text.slice(0, 80) }, "incoming message");

  if (!isWithinBusinessHours()) {
    const biz = config.businessName || "notre entreprise";
    const hours = config.businessHours || `${config.businessOpenTime || "09:00"}–${config.businessCloseTime || "18:00"}`;
    const reply = `Merci pour votre message. ${biz} est actuellement fermé.\nHoraires d'ouverture : ${hours} (${config.businessTimezone || "Europe/Paris"}).\n\nVous pouvez laisser votre message ici, nous vous répondrons dès la réouverture.`;
    await sock.sendMessage(from, { text: reply });
    await saveMessage(accId, from, "bot", reply);
    logger.info({ from }, "auto-reply sent (out of hours)");
    return;
  }

  let reply: string;
  if (isGreeting(text)) {
    reply = buildGreetingReply();
  } else if (isThanks(text)) {
    const biz = config.businessName || "notre équipe";
    reply = `Avec plaisir ! Si vous avez d’autres questions concernant ${biz}, je suis là pour vous aider.`;
  } else {
    reply = await generateAiReply(text, from, accId);
  }

  await sock.sendMessage(from, { text: reply });
  await saveMessage(accId, from, "bot", reply);
  logger.info({ from }, "auto-reply sent");
}

const app = Fastify({ logger: false });

app.get("/health", async () => ({ ok: true, status: currentStatus }));

app.get("/status", async () => ({
  status: currentStatus,
  hasQr: !!lastQrDataUrl,
  hasPairingCode: !!lastPairingCode,
  pairingCode: lastPairingCode,
  disconnectReason: lastDisconnectReason,
}));

app.get("/config", async () => ({ config, activeAccountId }));

app.post("/config", async (req, reply) => {
  const body = req.body as Partial<AppConfig>;
  config = { ...config, ...body };
  saveConfig(config); // keep local backup
  await pool.query("UPDATE accounts SET config = $1 WHERE id = $2", [JSON.stringify(config), activeAccountId]);
  return { ok: true, config, activeAccountId };
});

app.get("/accounts", async () => {
  const res = await pool.query("SELECT id, name, created_at FROM accounts ORDER BY created_at ASC");
  return { accounts: res.rows, activeAccountId };
});

app.post("/accounts", async (req, reply) => {
  const body = req.body as { id?: string; name?: string };
  const id = (body.id || `acc_${Date.now()}`).replace(/[^a-zA-Z0-9_-]/g, "");
  const name = body.name || "Nouveau compte";
  try {
    await pool.query("INSERT INTO accounts (id, name, config, created_at) VALUES ($1,$2,$3,$4)", [id, name, JSON.stringify(defaultConfig), Date.now()]);
    return { ok: true, id, name };
  } catch (e) {
    return reply.code(400).send({ error: "Account id may already exist" });
  }
});

app.post("/accounts/active", async (req, reply) => {
  const body = req.body as { id?: string };
  if (!body?.id) return reply.code(400).send({ error: "id required" });
  const res = await pool.query("SELECT id, config FROM accounts WHERE id = $1", [body.id]);
  if (res.rows.length === 0) return reply.code(404).send({ error: "Account not found" });
  activeAccountId = body.id;
  config = { ...defaultConfig, ...(res.rows[0].config || {}) };
  // disconnect current socket so user can reconnect for new account
  if (sock) {
    try { sock.end(undefined); } catch {}
    sock = null;
  }
  setStatus("disconnected");
  lastQrDataUrl = null;
  lastPairingCode = null;
  return { ok: true, activeAccountId, config };
});

app.get("/qr", async (req, reply) => {
  if (!lastQrDataUrl) {
    return reply.code(404).send({ error: "No QR available. Call POST /connect/qr first." });
  }
  const html = `<!doctype html><html><head><meta charset="utf-8"><title>WhatsApp QR</title></head>
<body style="font-family:sans-serif;max-width:520px;margin:2rem auto;padding:0 1rem;">
  <h2>Scanner ce QR avec WhatsApp</h2>
  <p>WhatsApp → Appareils liés → Lier un appareil</p>
  <img src="${lastQrDataUrl}" alt="QR Code" style="width:320px;height:320px;border:1px solid #ccc;"/>
  <p><a href="/qr">Rafraîchir</a> · <a href="/">← Retour</a></p>
</body></html>`;
  reply.type("text/html").send(html);
});

app.get("/qr.png", async (req, reply) => {
  if (!lastQrDataUrl) return reply.code(404).send({ error: "No QR available" });
  const base64 = lastQrDataUrl.split(",")[1];
  const buf = Buffer.from(base64, "base64");
  reply.type("image/png").send(buf);
});

app.post("/connect/qr", async () => {
  lastQrDataUrl = null;
  lastPairingCode = null;
  setStatus("connecting");
  await startSocket("qr");
  return { ok: true, message: "QR generation started." };
});

app.post("/connect/pairing", async (req, reply) => {
  const body = req.body as { phone?: string };
  if (!body?.phone || body.phone.replace(/[^0-9]/g, "").length < 8) {
    return reply.code(400).send({ error: "phone is required (international format)" });
  }
  lastQrDataUrl = null;
  lastPairingCode = null;
  setStatus("connecting");
  await startSocket("pairing", body.phone);
  return { ok: true, message: "Pairing code requested." };
});

app.post("/disconnect", async (req, reply) => {
  if (sock) {
    try { await sock.logout(); } catch (e) { logger.warn(e); }
    try { sock.end(undefined); } catch {}
    sock = null;
  }
  setStatus("disconnected");
  lastQrDataUrl = null;
  lastPairingCode = null;
  return { ok: true };
});

app.get("/", async (req, reply) => {
  const html = `<!doctype html>
<html lang="fr">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <meta name="theme-color" content="#f6f7f5"/>
  <title>Clair — Automatisation WhatsApp</title>
  <style>
    @import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@400;500;600;700;800&display=swap');
    :root{--ink:#172824;--muted:#75827d;--line:#e8ece8;--paper:#f6f7f5;--white:#fff;--green:#1d7457;--mint:#e6f3ec;--lime:#c9f06a;--orange:#fff3e8;--shadow:0 16px 48px rgba(28,47,38,.07)}
    *{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);font-family:'DM Sans',sans-serif;font-size:14px;line-height:1.55}button,input,textarea{font:inherit}button{cursor:pointer} .layout{min-height:100vh;display:grid;grid-template-columns:252px 1fr}
    aside{background:#fff;border-right:1px solid var(--line);padding:26px 18px;display:flex;flex-direction:column;gap:34px}.brand{display:flex;align-items:center;gap:11px;padding:0 9px}.brandmark{width:38px;height:38px;border-radius:13px;background:var(--green);color:white;display:grid;place-items:center}.brandname{font:800 20px Manrope,sans-serif;letter-spacing:-.8px}.brandname span{color:var(--green)}.navlabel{font-size:10px;letter-spacing:1.5px;text-transform:uppercase;color:#9aa49f;font-weight:700;padding:0 12px;margin-bottom:9px}.nav{display:grid;gap:5px}.nav a{color:#687670;text-decoration:none;padding:11px 12px;border-radius:11px;display:flex;gap:12px;align-items:center;font-weight:600}.nav a.active{background:#edf5ef;color:var(--green)}.nav svg{width:18px;height:18px;stroke:currentColor;fill:none;stroke-width:1.8}.side-bottom{margin-top:auto}.help{background:#f6f8f5;border:1px solid var(--line);padding:16px;border-radius:15px}.help strong{display:block;margin-bottom:5px}.help p{color:var(--muted);font-size:12px;margin:0 0 10px}.help a{font-size:12px;color:var(--green);font-weight:700;text-decoration:none}.profile{display:flex;gap:10px;align-items:center;margin:18px 5px 0}.avatar{width:34px;height:34px;border-radius:50%;background:#dce8df;color:var(--green);display:grid;place-items:center;font-weight:800}.profile b{font-size:12px;display:block}.profile small{font-size:11px;color:var(--muted)}
    main{min-width:0;padding:0 44px 60px}.topbar{height:78px;display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid var(--line);margin-bottom:34px}.crumb{color:var(--muted);font-size:13px}.crumb b{color:var(--ink)}.topright{display:flex;align-items:center;gap:12px}.account-select{border:1px solid var(--line);background:white;border-radius:10px;padding:9px 12px;color:var(--ink);font-weight:600}.icon-btn{width:38px;height:38px;border:1px solid var(--line);background:white;border-radius:11px;color:#66736c;display:grid;place-items:center}.icon-btn svg{width:17px;height:17px;stroke:currentColor;fill:none;stroke-width:1.8}
    .container{max-width:1120px;margin:auto}.heading{display:flex;justify-content:space-between;align-items:end;margin-bottom:25px}.eyebrow{color:var(--green);font-size:11px;letter-spacing:1.6px;text-transform:uppercase;font-weight:800;margin:0 0 9px}.heading h1{font:800 32px/1.15 Manrope,sans-serif;letter-spacing:-1.2px;margin:0}.heading p{color:var(--muted);margin:9px 0 0}.live-pill{border:1px solid var(--line);border-radius:99px;padding:8px 13px;background:white;display:flex;align-items:center;gap:8px;color:#66736c;font-weight:600;font-size:12px}.dot{width:8px;height:8px;border-radius:50%;background:#b4beb8}.dot.online{background:#28a36a;box-shadow:0 0 0 4px #e7f6ed}.dot.busy{background:#e9a43b;box-shadow:0 0 0 4px #fff3dc}
    .grid{display:grid;grid-template-columns:minmax(0,1.55fr) minmax(280px,.8fr);gap:18px;align-items:start}.card{background:white;border:1px solid var(--line);border-radius:18px;box-shadow:var(--shadow)}.connect{overflow:hidden}.connect-head{padding:24px 25px 19px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;align-items:flex-start}.connect-head h2,.card-title{font:700 18px Manrope,sans-serif;margin:0;letter-spacing:-.4px}.connect-head p{color:var(--muted);margin:5px 0 0;font-size:13px}.step-tag{font-size:11px;font-weight:700;color:var(--green);background:var(--mint);padding:6px 10px;border-radius:99px}.connect-body{padding:25px}.method-label{font-size:11px;text-transform:uppercase;letter-spacing:1.2px;color:var(--muted);font-weight:800;margin:0 0 8px}.method-title{font:700 22px Manrope,sans-serif;letter-spacing:-.5px;margin:0}.method-desc{color:var(--muted);margin:6px 0 21px;max-width:510px}.phone-row{display:flex;gap:10px}.phone-wrap{position:relative;flex:1}.phone-icon{position:absolute;left:14px;top:50%;transform:translateY(-50%);font-size:17px;color:#89958f}.phone{width:100%;height:49px;border:1px solid #dfe6df;border-radius:11px;background:#fbfcfb;padding:0 14px 0 42px;outline:none;transition:.2s}.phone:focus,.field:focus{border-color:#7dae94;box-shadow:0 0 0 3px #e5f2e9}.primary{border:0;background:var(--green);color:white;border-radius:11px;padding:0 19px;font-weight:700;min-height:49px;transition:.18s}.primary:hover{background:#155f46;transform:translateY(-1px)}.primary:disabled{opacity:.55;cursor:wait}.validation{color:#b04a32;font-size:12px;min-height:18px;margin:7px 0 0}.steps{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-top:22px}.step{background:#f7f9f7;border-radius:12px;padding:13px 12px;min-height:92px}.step-num{width:22px;height:22px;border-radius:50%;background:#e4f1e8;color:var(--green);font-size:11px;font-weight:800;display:grid;place-items:center;margin-bottom:8px}.step b{font-size:12px;display:block}.step span{font-size:11px;color:var(--muted);display:block;margin-top:3px}.code-panel{display:none;margin-top:19px;padding:17px 18px;border-radius:13px;background:#f1f7ee;border:1px solid #dcebd9}.code-panel.show{display:flex;align-items:center;justify-content:space-between;gap:10px}.code-caption{font-size:11px;color:#617267;font-weight:700;text-transform:uppercase;letter-spacing:1px}.code-value{font:800 25px Manrope,sans-serif;letter-spacing:4px;color:var(--green);margin-top:2px}.copy-btn{border:1px solid #d4e2d6;border-radius:9px;background:white;padding:9px 12px;color:var(--green);font-weight:700;font-size:12px}.notice{font-size:11px;color:#78857e;margin:12px 0 0}.divider{height:1px;background:var(--line);margin:21px 0 15px}.quiet-link{border:0;background:none;padding:0;color:#87938c;font-size:12px;text-decoration:underline;text-underline-offset:3px}.connect-footer{display:flex;justify-content:space-between;align-items:center}.danger{border:0;background:#fff4f1;color:#a65440;border-radius:9px;padding:9px 12px;font-size:12px;font-weight:700}.statusline{display:flex;align-items:center;gap:8px;color:var(--muted);font-size:12px}.statusline b{color:var(--ink)}
    .right-col{display:grid;gap:16px}.info-card{padding:21px}.info-card h3{font:700 15px Manrope,sans-serif;margin:0 0 16px}.status-hero{background:#f0f7f1;border-radius:13px;padding:17px;display:flex;gap:12px;align-items:center}.status-icon{width:40px;height:40px;background:white;border-radius:12px;display:grid;place-items:center;color:var(--green);font-size:19px}.status-hero strong{display:block;font-size:13px}.status-hero small{color:var(--muted);font-size:11px}.stat-row{display:flex;justify-content:space-between;padding:12px 0;border-bottom:1px solid #f0f2f0;font-size:12px}.stat-row:last-child{border:0;padding-bottom:0}.stat-row span{color:var(--muted)}.status-code{color:var(--green);font-weight:700}.banner{display:flex;gap:12px;padding:14px 16px;background:var(--orange);border:1px solid #f5e3d2;border-radius:13px;color:#805631;font-size:12px}.banner b{display:block;color:#624522;margin-bottom:2px}.banner-icon{font-size:17px}.section-head{display:flex;align-items:center;justify-content:space-between;margin:32px 0 15px}.section-head h2{font:700 19px Manrope,sans-serif;letter-spacing:-.4px;margin:0}.section-head span{color:var(--muted);font-size:12px}.settings{padding:23px 25px}.settings h3{font:700 15px Manrope,sans-serif;margin:0 0 16px}.form-grid{display:grid;grid-template-columns:1fr 1fr;gap:0 17px}.field-group{margin-bottom:13px}.field-group.full{grid-column:1/-1}.field-group label{display:block;font-size:12px;color:#45534c;font-weight:700;margin-bottom:6px}.field{width:100%;border:1px solid #e1e7e2;border-radius:9px;padding:10px 11px;background:#fff;outline:none;resize:vertical;min-height:41px}.field textarea{min-height:100px}.field-hint{color:var(--muted);font-size:11px;margin:-1px 0 7px}.actions{display:flex;align-items:center;gap:12px;margin-top:6px}.save{min-height:42px}.saved{font-size:12px;color:var(--green);font-weight:700}.accounts{padding:22px 25px}.account-list{display:grid;gap:8px}.account-item{display:flex;align-items:center;justify-content:space-between;padding:12px 13px;border:1px solid var(--line);border-radius:11px}.account-item b{font-size:13px}.account-item small{display:block;color:var(--muted);font-size:11px}.account-item button{background:#f0f6f1;border:0;color:var(--green);border-radius:8px;padding:7px 10px;font-size:11px;font-weight:700}.create-row{display:flex;gap:8px;margin-top:13px}.create-row .field{max-width:280px}.create-row button{min-height:41px}.warn{display:none;margin:0 0 16px;background:#fff7eb;border:1px solid #f2dfbf;color:#885d28;border-radius:11px;padding:12px 15px;font-size:12px}.mobile-menu{display:none}
    @media(max-width:1000px){main{padding:0 24px 45px}.layout{grid-template-columns:220px 1fr}.grid{grid-template-columns:1fr}.right-col{grid-template-columns:1fr 1fr}.banner{grid-column:1/-1}}
    @media(max-width:720px){.layout{display:block}aside{display:none}main{padding:0 16px 40px}.topbar{height:65px;margin-bottom:25px}.mobile-menu{display:grid}.heading{align-items:flex-start;gap:10px}.heading h1{font-size:27px}.live-pill{font-size:0;padding:10px}.live-pill .dot{margin:0}.topright{gap:7px}.account-select{max-width:145px}.connect-head,.connect-body,.settings,.accounts{padding:19px}.wizard-progress{padding:15px}.progress-step{gap:4px;font-size:10px}.progress-step i{width:21px;height:21px}.wizard-nav{padding:10px}.wizard-nav .saved{font-size:10px}.wizard-page .section-head{align-items:flex-start;flex-direction:column;gap:4px}.phone-row{flex-direction:column}.primary{width:100%}.steps{grid-template-columns:1fr}.step{min-height:0;display:grid;grid-template-columns:22px 1fr;column-gap:10px;align-items:center}.step-num{grid-row:span 2;margin:0}.right-col{grid-template-columns:1fr}.banner{grid-column:auto}.form-grid{grid-template-columns:1fr}.field-group.full{grid-column:auto}.connect-footer{align-items:flex-start;gap:8px;flex-direction:column}}
  </style>
</head>
<body>
<div class="layout">
  <aside>
    <div class="brand"><div class="brandmark"><svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M20.5 11.5a8.4 8.4 0 0 1-12.4 7.4L3 20l1.2-4.8A8.5 8.5 0 1 1 20.5 11.5Z"/><path d="M8.5 8.5c.6 2 2.2 3.6 4.2 4.2"/></svg></div><div class="brandname">clair<span>.</span></div></div>
    <div><div class="navlabel">Espace de travail</div><nav class="nav"><a class="active" href="#dashboard"><svg viewBox="0 0 24 24"><rect x="3" y="3" width="8" height="8" rx="2"/><rect x="13" y="3" width="8" height="5" rx="2"/><rect x="13" y="10" width="8" height="11" rx="2"/><rect x="3" y="13" width="8" height="8" rx="2"/></svg>Vue d’ensemble</a><a href="#" onclick="goToStep(5);return false"><svg viewBox="0 0 24 24"><path d="M12 3v12m0 0 4-4m-4 4-4-4"/><path d="M5 16v4h14v-4"/></svg>Connexion WhatsApp</a><a href="#" onclick="goToStep(1);return false"><svg viewBox="0 0 24 24"><path d="M4 21V5l8-3 8 3v16M9 21v-5h6v5M8 8h.01M12 8h.01M16 8h.01M8 12h.01M16 12h.01"/></svg>Profil entreprise</a></nav></div>
    <div class="side-bottom"><div class="help"><strong>Besoin d’un coup de main ?</strong><p>Connectez votre compte en quelques étapes simples.</p><a href="#" onclick="goToStep(5);return false">Voir le guide de connexion →</a></div><div class="profile"><div class="avatar">C</div><div><b>Votre espace</b><small>Administrateur</small></div></div></div>
  </aside>
  <main id="dashboard">
    <div class="topbar"><div class="crumb"><button class="icon-btn mobile-menu" aria-label="Menu">☰</button> Tableau de bord <span style="color:#b4bcb7"> / </span> <b>Vue d’ensemble</b></div><div class="topright"><span class="account-select" id="accountSelect">Compte principal</span><button class="icon-btn" onclick="refreshStatus()" aria-label="Actualiser"><svg viewBox="0 0 24 24"><path d="M20 7v5h-5M4 17v-5h5"/><path d="M5.5 9A7 7 0 0 1 18 6l2 2M4 16l2 2a7 7 0 0 0 12.5-3"/></svg></button></div></div>
    <div class="container">
      <div class="heading"><div><p class="eyebrow">Votre espace WhatsApp</p><h1>Bonjour, bienvenue.</h1><p>Configurez votre assistant et gérez votre connexion en un seul endroit.</p></div><div class="live-pill"><i class="dot" id="liveDot"></i><span id="liveLabel">Vérification…</span></div></div>
      <div class="warn" id="warnBox"></div>
      <div class="wizard-progress" aria-label="Progression de la configuration">
        <div class="progress-top"><div><span class="progress-kicker">CONFIGURATION GUIDÉE</span><strong id="wizardTitle">Votre entreprise</strong></div><span class="progress-count" id="wizardCount">Étape 1 sur 5</span></div>
        <div class="progress-track"><div class="progress-fill" id="progressFill"></div></div>
        <div class="progress-steps" id="progressSteps"><button class="progress-step active" onclick="goToStep(1)"><i>1</i><span>Entreprise</span></button><button class="progress-step" onclick="goToStep(2)"><i>2</i><span>Services</span></button><button class="progress-step" onclick="goToStep(3)"><i>3</i><span>Horaires</span></button><button class="progress-step" onclick="goToStep(4)"><i>4</i><span>Coordonnées</span></button><button class="progress-step" onclick="goToStep(5)"><i>5</i><span>WhatsApp</span></button></div>
      </div>
      <div class="wizard-page active" data-step="1">
        <div class="section-head"><h2>Présentez votre entreprise</h2><span>Quelques informations pour commencer.</span></div>
        <section class="card settings"><h3>Votre identité</h3><div class="form-grid">
          <div class="field-group"><label for="ownerFirstName">Prénom du responsable</label><input class="field" id="ownerFirstName" placeholder="Ex. Jean"/></div><div class="field-group"><label for="ownerLastName">Nom du responsable</label><input class="field" id="ownerLastName" placeholder="Ex. Dupont"/></div>
          <div class="field-group full"><label for="businessName">Nom de l’entreprise <span style="color:#bd5948">*</span></label><input class="field" id="businessName" placeholder="Ex. Ma Société"/></div>
          <div class="field-group full"><label for="businessDescription">Présentation courte</label><textarea class="field" id="businessDescription" rows="3" placeholder="Votre activité et votre positionnement…"></textarea></div>
        </div></section>
      </div>
      <div class="wizard-page" data-step="2">
        <div class="section-head"><h2>Vos services et offres</h2><span>Ces informations aident l’assistant à bien répondre.</span></div>
        <section class="card settings"><h3>Ce que vous proposez</h3><div class="form-grid">
          <div class="field-group full"><label for="businessServices">Services ou produits</label><textarea class="field" id="businessServices" rows="4" placeholder="Décrivez vos principaux services ou produits…"></textarea></div>
          <div class="field-group full"><label for="businessDoc">Informations détaillées <span style="color:#bd5948">*</span></label><p class="field-hint">Ajoutez vos offres, tarifs, conditions, questions fréquentes et zones desservies.</p><textarea class="field" id="businessDoc" rows="8" placeholder="Ex. Nos prestations…&#10;Tarif A : …&#10;Questions fréquentes : …"></textarea></div>
        </div></section>
      </div>
      <div class="wizard-page" data-step="3">
        <div class="section-head"><h2>Vos horaires</h2><span>Indiquez quand votre équipe peut répondre.</span></div>
        <section class="card settings"><h3>Disponibilités de l’entreprise</h3><div class="form-grid">
          <div class="field-group full"><label for="businessHours">Horaires affichés aux clients</label><input class="field" id="businessHours" placeholder="Lun–Ven, 9 h–18 h"/></div>
          <div class="field-group full"><label for="businessTimezone">Fuseau horaire</label><input class="field" id="businessTimezone" placeholder="Europe/Paris"/></div>
          <div class="field-group"><label for="businessOpenTime">Heure d’ouverture</label><input class="field" id="businessOpenTime" type="time" value="09:00"/></div><div class="field-group"><label for="businessCloseTime">Heure de fermeture</label><input class="field" id="businessCloseTime" type="time" value="18:00"/></div>
        </div></section>
      </div>
      <div class="wizard-page" data-step="4">
        <div class="section-head"><h2>Vos coordonnées</h2><span>Ajoutez les moyens de vous joindre et de vous trouver.</span></div>
        <section class="card settings"><h3>Où vous joindre</h3><div class="form-grid">
          <div class="field-group full"><label for="businessAddress">Adresse</label><input class="field" id="businessAddress" placeholder="Adresse de l’entreprise"/></div>
          <div class="field-group full"><label for="businessWebsite">Site internet</label><input class="field" id="businessWebsite" type="url" placeholder="https://…"/></div>
          <div class="field-group full"><label for="businessPhone">Téléphone de contact</label><input class="field" id="businessPhone" type="tel" placeholder="+33…"/></div>
        </div></section>
      </div>
      <div class="wizard-page" data-step="5">
        <div class="section-head"><h2>Connectez WhatsApp</h2><span>Dernière étape : associez votre numéro professionnel.</span></div>
        <div class="grid">
          <section class="card connect" id="connexion">
            <div class="connect-head"><div><h2>Connexion par code</h2><p>Associez votre numéro sans scanner de QR code.</p></div><span class="step-tag">SIMPLE</span></div>
            <div class="connect-body">
              <p class="method-label">Jumelage WhatsApp</p><h3 class="method-title">Recevez votre code de jumelage</h3><p class="method-desc">Saisissez le numéro WhatsApp de votre entreprise. Le code à usage unique apparaîtra ici.</p>
              <div class="phone-row"><div class="phone-wrap"><span class="phone-icon">＋</span><input class="phone" id="phone" type="tel" inputmode="tel" placeholder="33 6 12 34 56 78" autocomplete="tel" aria-label="Numéro WhatsApp au format international"/></div><button class="primary" id="pairButton" onclick="startPairing()">Obtenir mon code <span aria-hidden="true">→</span></button></div><p class="validation" id="pairingOut" aria-live="polite"></p>
              <div class="code-panel" id="codePanel"><div><div class="code-caption">Votre code de jumelage</div><div class="code-value" id="codeValue">—</div></div><button class="copy-btn" onclick="copyCode()">Copier le code</button></div>
              <div class="steps"><div class="step"><span class="step-num">1</span><b>Ouvrez WhatsApp</b><span>Sur le téléphone associé au numéro.</span></div><div class="step"><span class="step-num">2</span><b>Appareils connectés</b><span>Menu ⋮ ou Réglages → Appareils connectés.</span></div><div class="step"><span class="step-num">3</span><b>Lier avec un numéro</b><span>Saisissez le code affiché ci-dessus.</span></div></div>
              <p class="notice">Utilisez le numéro complet avec l’indicatif du pays, sans le signe « + ». Exemple : 33612345678.</p>
              <div class="divider"></div><div class="connect-footer"><div class="statusline"><i class="dot" id="statusDot"></i><span id="statusText">Statut : vérification…</span></div><button class="danger" onclick="disconnect()">Déconnecter le compte</button></div>
            </div>
          </section>
          <div class="right-col"><section class="card info-card"><h3>État de la connexion</h3><div class="status-hero"><div class="status-icon">◉</div><div><strong id="statusTitle">En attente de connexion</strong><small id="statusSub">Connectez un numéro pour démarrer</small></div></div><div style="margin-top:11px"><div class="stat-row"><span>Compte actif</span><b id="activeAcc">—</b></div><div class="stat-row"><span>Mode</span><b class="status-code">Code de jumelage</b></div><div class="stat-row"><span>Automatisation</span><b id="autoState">En attente</b></div></div></section><div class="banner"><span class="banner-icon">✦</span><div><b>Configuration presque terminée</b>Une fois WhatsApp connecté, votre assistant pourra répondre selon les informations ajoutées dans les étapes précédentes.</div></div></div>
        </div>
      </div>
      <div class="wizard-nav"><button class="back-btn" id="backButton" onclick="previousStep()">← Précédent</button><div class="nav-center"><span id="saveMsg" class="saved" aria-live="polite">Vos informations sont enregistrées automatiquement.</span></div><button class="primary next-btn" id="nextButton" onclick="nextStep()">Suivant <span aria-hidden="true">→</span></button></div>
    </div>
  </main>
</div>
<script>
const fields=["ownerFirstName","ownerLastName","businessName","businessDescription","businessServices","businessDoc","businessHours","businessTimezone","businessOpenTime","businessCloseTime","businessAddress","businessWebsite","businessPhone"];
let latestCode='';
function checkWarn(c){const missing=[];if(!c.businessName||!c.businessName.trim())missing.push('le nom de l’entreprise');if(!c.businessDoc||!c.businessDoc.trim())missing.push('les informations détaillées (services, tarifs, etc.)');const box=document.getElementById('warnBox');if(missing.length){box.style.display='block';box.textContent='Pour obtenir de meilleures réponses automatiques, renseignez au minimum : '+missing.join(' et ')+'. Sans ces informations, les réponses peuvent rester génériques.'}else{box.style.display='none';box.textContent=''}}
async function loadConfig(){try{const r=await fetch('/config');const j=await r.json();const c=j.config||{};document.getElementById('activeAcc').textContent=j.activeAccountId||'—';fields.forEach(f=>{const el=document.getElementById(f);if(el)el.value=c[f]||''});if(!document.getElementById('businessTimezone').value)document.getElementById('businessTimezone').value='Europe/Paris';if(!document.getElementById('businessOpenTime').value)document.getElementById('businessOpenTime').value='09:00';if(!document.getElementById('businessCloseTime').value)document.getElementById('businessCloseTime').value='18:00';checkWarn(c)}catch(e){console.error(e)}}
async function saveConfig(silent=true){const payload={};fields.forEach(f=>payload[f]=document.getElementById(f).value);const btn=document.getElementById('nextButton');if(btn)btn.disabled=true;const msg=document.getElementById('saveMsg');try{if(msg)msg.textContent='Enregistrement…';const r=await fetch('/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});const j=await r.json();if(msg)msg.textContent=j.ok?'Étape enregistrée.':'Une erreur est survenue.';checkWarn(j.config||payload);return !!j.ok}catch(e){if(msg)msg.textContent='Impossible d’enregistrer.';return false}finally{if(btn)btn.disabled=false;if(!silent&&msg)setTimeout(()=>msg.textContent='Vos informations sont enregistrées automatiquement.',3500)}}
let currentWizardStep=1;const wizardTitles=['Votre entreprise','Services et offres','Horaires','Coordonnées','Connexion WhatsApp'];
function renderWizard(){document.querySelectorAll('.wizard-page').forEach(p=>p.classList.toggle('active',Number(p.dataset.step)===currentWizardStep));document.querySelectorAll('.progress-step').forEach((b,i)=>{b.classList.toggle('active',i+1===currentWizardStep);b.classList.toggle('done',i+1<currentWizardStep)});document.getElementById('wizardTitle').textContent=wizardTitles[currentWizardStep-1];document.getElementById('wizardCount').textContent='Étape '+currentWizardStep+' sur 5';document.getElementById('progressFill').style.width=((currentWizardStep-1)/4*100)+'%';document.getElementById('backButton').disabled=currentWizardStep===1;document.getElementById('nextButton').innerHTML=currentWizardStep===5?'Terminer ✓':'Suivant <span aria-hidden="true">→</span>';document.querySelector('.crumb b').textContent=wizardTitles[currentWizardStep-1];}
async function goToStep(n){if(n<1||n>5||n===currentWizardStep)return;if(n>currentWizardStep){const ok=await saveConfig(true);if(!ok)return}currentWizardStep=n;renderWizard();window.scrollTo({top:0,behavior:'smooth'})}
function previousStep(){if(currentWizardStep>1){currentWizardStep--;renderWizard();window.scrollTo({top:0,behavior:'smooth'})}}
async function nextStep(){if(currentWizardStep<5){await goToStep(currentWizardStep+1)}else{const ok=await saveConfig(false);const msg=document.getElementById('saveMsg');if(ok&&msg)msg.textContent='Configuration enregistrée. Vous pouvez maintenant connecter WhatsApp.'}}

async function refreshStatus(){try{const r=await fetch('/status');const j=await r.json();const map={connected:['Connecté','Votre compte WhatsApp est prêt','Connecté'],connecting:['Connexion en cours','Préparation de votre jumelage','En cours'],pairing_code:['Code prêt à saisir','Consultez le code ci-dessous','En attente de jumelage'],qr_ready:['Connexion en attente','Un QR est disponible côté serveur','En attente'],disconnected:['En attente de connexion','Connectez un numéro pour démarrer','Déconnecté']};const [title,sub,label]=map[j.status]||map.disconnected;document.getElementById('statusTitle').textContent=title;document.getElementById('statusSub').textContent=sub;document.getElementById('liveLabel').textContent=label;document.getElementById('statusText').innerHTML='Statut : <b>'+label+'</b>';document.getElementById('autoState').textContent=j.status==='connected'?'Prête':'En attente';const online=j.status==='connected',busy=j.status==='connecting'||j.status==='pairing_code';['liveDot','statusDot'].forEach(id=>{document.getElementById(id).className='dot'+(online?' online':busy?' busy':'')});if(j.pairingCode){latestCode=j.pairingCode;document.getElementById('codeValue').textContent=j.pairingCode;document.getElementById('codePanel').classList.add('show');document.getElementById('pairingOut').textContent='Code généré. Saisissez-le dans WhatsApp avant son expiration.'}else if(j.status==='connected'){document.getElementById('codePanel').classList.remove('show');document.getElementById('pairingOut').textContent='Votre compte est connecté.'}}catch(e){document.getElementById('liveLabel').textContent='Serveur indisponible'}}
async function startPairing(){const phone=document.getElementById('phone').value.trim();const digits=phone.replace(/[^0-9]/g,'');const out=document.getElementById('pairingOut');if(digits.length<8){out.textContent='Entrez un numéro complet avec son indicatif pays.';return}const btn=document.getElementById('pairButton');btn.disabled=true;out.style.color='#75827d';out.textContent='Préparation du code…';try{const r=await fetch('/connect/pairing',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone})});const j=await r.json();if(j.error){out.style.color='#b04a32';out.textContent=j.error}else{out.textContent='Demande envoyée. Le code va apparaître ici dans quelques secondes.';document.getElementById('codePanel').classList.add('show');setTimeout(refreshStatus,2300)}}catch(e){out.style.color='#b04a32';out.textContent='Impossible de joindre le serveur. Réessayez.'}finally{setTimeout(()=>btn.disabled=false,1800)}}
async function copyCode(){if(!latestCode)return;try{await navigator.clipboard.writeText(latestCode);const b=document.querySelector('.copy-btn');b.textContent='Copié !';setTimeout(()=>b.textContent='Copier le code',1800)}catch(e){document.getElementById('pairingOut').textContent='Copie impossible : sélectionnez le code manuellement.'}}
async function disconnect(){if(!confirm('Voulez-vous déconnecter le compte WhatsApp actif ?'))return;await fetch('/disconnect',{method:'POST'});latestCode='';document.getElementById('codePanel').classList.remove('show');refreshStatus()}
document.getElementById('phone').addEventListener('keydown',e=>{if(e.key==='Enter')startPairing()});renderWizard();loadConfig();refreshStatus();setInterval(refreshStatus,3000);
</script>
</body>
</html>`;
  reply.type("text/html").send(html);
});

const port = Number(process.env.PORT || 3000);
initDb()
  .then(() => {
    app.listen({ port, host: "0.0.0.0" }).then(() => {
      logger.info({ port, CONFIG_PATH, SESSIONS_DIR }, "HTTP server listening (Postgres)");
    });
  })
  .catch((err) => {
    logger.error(err, "Failed to init DB");
    process.exit(1);
  });
