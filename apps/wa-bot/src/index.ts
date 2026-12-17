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
<html>
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <title>WA Automation - Configuration</title>
  <style>
    *{box-sizing:border-box;margin:0;padding:0}
    body{font-family:"Segoe UI",system-ui,-apple-system,sans-serif;background:linear-gradient(180deg,#eef2f7 0%,#f8fafc 40%,#f1f5f9 100%);min-height:100vh;color:#0f172a;line-height:1.6}
    .container{max-width:980px;margin:0 auto;padding:2rem 1.25rem 3rem}
    .page-header{margin-bottom:2rem;padding-bottom:1.5rem;border-bottom:1px solid #e2e8f0}
    .page-header h1{font-size:2rem;font-weight:700;color:#0f172a;letter-spacing:-0.02em;margin-bottom:.5rem}
    .page-header .subtitle{color:#475569;font-size:1.05rem;max-width:65ch}
    .card{background:#ffffff;border:1px solid #e2e8f0;border-radius:14px;padding:1.75rem 2rem;margin-bottom:1.5rem;box-shadow:0 4px 6px -1px rgba(0,0,0,.05),0 2px 4px -2px rgba(0,0,0,.05)}
    .card-title{font-size:1.2rem;font-weight:600;color:#1e293b;margin-bottom:1.25rem;padding-bottom:.75rem;border-bottom:2px solid #e2e8f0}
    .warn{background:linear-gradient(135deg,#fffbeb 0%,#fef3c7 100%);border:1px solid #f59e0b;border-left:4px solid #d97706;color:#78350f;padding:1rem 1.25rem;border-radius:10px;margin-bottom:1.5rem;font-size:.95rem}
    .btn{display:inline-flex;align-items:center;gap:.35rem;padding:.6rem 1.25rem;cursor:pointer;background:#0d9488;color:#fff;border:none;border-radius:8px;font-size:.9rem;font-weight:500;transition:background .15s ease,transform .1s ease}
    .btn:hover{background:#0f766e}
    .btn:active{transform:scale(0.98)}
    .btn-secondary{background:#334155}
    .btn-secondary:hover{background:#1e293b}
    .btn-outline{background:#fff;color:#334155;border:1px solid #cbd5e1}
    .btn-outline:hover{background:#f1f5f9}
    .form-group{margin-bottom:1.25rem}
    .form-group:last-child{margin-bottom:0}
    label{display:block;margin-bottom:.4rem;font-weight:500;font-size:.875rem;color:#334155}
    .field-hint{font-size:.8rem;color:#64748b;margin-top:.25rem}
    input[type="text"],input[type="time"],input:not([type]),textarea{width:100%;padding:.65rem .85rem;border:1px solid #cbd5e1;border-radius:8px;font-size:.95rem;background:#fff;color:#0f172a;transition:border-color .15s,box-shadow .15s}
    input::placeholder,textarea::placeholder{color:#94a3b8}
    input:focus,textarea:focus{outline:none;border-color:#0d9488;box-shadow:0 0 0 3px rgba(13,148,136,.15)}
    textarea{resize:vertical;min-height:80px}
    .muted{color:#64748b;font-size:.9rem}
    .row{display:grid;grid-template-columns:repeat(2,1fr);gap:1.5rem}
    @media(max-width:720px){.row{grid-template-columns:1fr}}
    code{background:#f1f5f9;color:#334155;padding:.2rem .45rem;border-radius:4px;font-size:.85em;font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
    a{color:#0d9488;text-decoration:none}
    a:hover{text-decoration:underline}
    .status-box{background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:1rem;margin:1rem 0}
    .status-box p{margin:.25rem 0}
    .actions{margin-top:1.25rem;padding-top:1.25rem;border-top:1px solid #e2e8f0;display:flex;flex-wrap:wrap;gap:.5rem;align-items:center}
    .save-msg{margin-left:.5rem;font-weight:500;color:#0d9488}
  </style>
</head>
<body>
  <div class="container">
    <header class="page-header">
      <h1>WhatsApp Automation</h1>
      <p class="subtitle">Renseignez les informations de votre entreprise, enregistrez, puis connectez WhatsApp (QR code ou code de jumelage) pour activer les réponses automatiques.</p>
    </header>

    <div id="warnBox" class="warn" style="display:none;"></div>

    <section class="card">
      <h2 class="card-title">1. Profil et informations entreprise</h2>
    <div class="row">
      <div>
        <label>Prénom (responsable)</label>
        <input id="ownerFirstName" placeholder="Ex: Jean"/>
      </div>
      <div>
        <label>Nom</label>
        <input id="ownerLastName" placeholder="Ex: Dupont"/>
      </div>
    </div>
    <label>Nom de l’entreprise *</label>
    <input id="businessName" placeholder="Ex: Ma Société SARL"/>
    <label>Description courte</label>
    <textarea id="businessDescription" rows="2" placeholder="Activité, positionnement..."></textarea>
    <label>Services / produits (résumé)</label>
    <textarea id="businessServices" rows="2" placeholder="Ex: Vente, SAV, rendez-vous..."></textarea>
    <label>Document descriptif complet (recommandé) *</label>
    <p class="muted">Colle ici une description complète: offres, <strong>tarifs/prix</strong>, conditions, FAQ, zones, etc. Le bot s’en servira pour répondre précisément.</p>
    <textarea id="businessDoc" rows="8" placeholder="Ex: Nos prestations...\nTarif A: ...\nTarif B: ..."></textarea>
    <label>Disponibilités / horaires (texte affiché)</label>
    <input id="businessHours" placeholder="Ex: Lun–Ven 9h–18h"/>
    <label>Fuseau horaire</label>
    <input id="businessTimezone" placeholder="Ex: Europe/Paris"/>
    <div class="row">
      <div>
        <label>Heure d'ouverture</label>
        <input id="businessOpenTime" type="time" value="09:00"/>
      </div>
      <div>
        <label>Heure de fermeture</label>
        <input id="businessCloseTime" type="time" value="18:00"/>
      </div>
    </div>
    <label>Adresse</label>
    <input id="businessAddress" placeholder="Adresse complète"/>
    <label>Site web</label>
    <input id="businessWebsite" placeholder="https://..."/>
    <label>Téléphone de contact</label>
    <input id="businessPhone" placeholder="+33..."/>
    <div class="actions">
      <button class="btn" type="button" onclick="saveConfig()">Enregistrer les informations</button>
      <span id="saveMsg" class="save-msg"></span>
    </div>
  </section>

  <section class="card">
    <h2 class="card-title">2. Connexion WhatsApp</h2>
    <div class="status-box">
      <p><strong>Statut :</strong> <span id="status">...</span></p>
      <p id="extra" class="muted"></p>
    </div>
    <div class="actions" style="border-top:none;padding-top:0;margin-top:0">
      <button class="btn btn-outline" type="button" onclick="refreshStatus()">Rafraîchir le statut</button>
    </div>

    <h3>Option A — QR Code</h3>
    <p class="muted">Générez un QR code puis scannez-le depuis WhatsApp (Appareils liés).</p>
    <div class="actions" style="border-top:none;padding-top:0">
      <button class="btn" type="button" onclick="startQr()">Générer le QR code</button>
      <a class="btn btn-outline" href="/qr" target="_blank" style="text-decoration:none">Ouvrir la page QR</a>
    </div>

    <h3>Option B — Code de jumelage</h3>
    <p class="muted">Numéro international sans le signe + (exemple : 33612345678).</p>
    <div class="form-group" style="max-width:320px">
      <input id="phone" type="text" placeholder="33612345678"/>
    </div>
    <div class="actions" style="border-top:none;padding-top:0">
      <button class="btn" type="button" onclick="startPairing()">Demander un code</button>
    </div>
    <p id="pairingOut" class="muted"></p>

    <h3>Déconnexion</h3>
    <div class="actions" style="border-top:none;padding-top:0">
      <button class="btn btn-secondary" type="button" onclick="disconnect()">Se déconnecter</button>
    </div>
  </section>
  </div>
<script>

<script>
const fields = ["ownerFirstName","ownerLastName","businessName","businessDescription","businessServices","businessDoc","businessHours","businessTimezone","businessOpenTime","businessCloseTime","businessAddress","businessWebsite","businessPhone"];

function checkWarn(c){
  const missing = [];
  if(!c.businessName || !c.businessName.trim()) missing.push("le nom de l’entreprise");
  if(!c.businessDoc || !c.businessDoc.trim()) missing.push("le document descriptif complet (services, tarifs, etc.)");
  const box = document.getElementById('warnBox');
  if(missing.length){
    box.style.display='block';
    box.textContent = "Attention : pour de meilleures réponses automatiques, renseignez au minimum : " + missing.join(" et ") + ". Sans ça, le bot répondra de façon générique.";
  } else {
    box.style.display='none';
    box.textContent='';
  }
}

async function loadConfig(){
  const r = await fetch('/config');
  const j = await r.json();
  const c = j.config || {};
  fields.forEach(f => { if(document.getElementById(f)) document.getElementById(f).value = c[f] || ''; });
  if(!document.getElementById('businessTimezone').value) document.getElementById('businessTimezone').value = 'Europe/Paris';
  if(!document.getElementById('businessOpenTime').value) document.getElementById('businessOpenTime').value = '09:00';
  if(!document.getElementById('businessCloseTime').value) document.getElementById('businessCloseTime').value = '18:00';
  checkWarn(c);
}
async function saveConfig(){
  const payload = {};
  fields.forEach(f => payload[f] = document.getElementById(f).value);
  const r = await fetch('/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  const j = await r.json();
  document.getElementById('saveMsg').textContent = j.ok ? 'Enregistré.' : 'Erreur.';
  checkWarn(j.config || payload);
  setTimeout(()=>document.getElementById('saveMsg').textContent='',3000);
}

async function refreshStatus(){
  const r = await fetch('/status');
  const j = await r.json();
  document.getElementById('status').textContent = 'Statut: ' + j.status;
  let extra = '';
  if(j.pairingCode) extra += 'Code de jumelage: ' + j.pairingCode + '\\n';
  if(j.disconnectReason) extra += 'Dernière raison: ' + j.disconnectReason;
  document.getElementById('extra').textContent = extra;
}
async function startQr(){ await fetch('/connect/qr',{method:'POST'}); setTimeout(refreshStatus,1500); alert('QR demandé. Ouvre "Ouvrir la page QR".'); }
async function startPairing(){
  const phone = document.getElementById('phone').value.trim();
  const r = await fetch('/connect/pairing',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone})});
  const j = await r.json();
  document.getElementById('pairingOut').textContent = j.error ? ('Erreur: '+j.error) : (j.message || 'OK');
  setTimeout(refreshStatus,3000);
}
async function disconnect(){ await fetch('/disconnect',{method:'POST'}); refreshStatus(); }
loadConfig();
refreshStatus();
setInterval(refreshStatus, 5000);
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
