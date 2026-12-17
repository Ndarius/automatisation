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
  businessTimezone: "Africa/Porto-Novo",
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
let lastQrUpdatedAt = 0;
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
      lastQrUpdatedAt = Date.now();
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
  lastQrUpdatedAt = 0;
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
        if (from.endsWith("@g.us")) continue; // ignore group messages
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
  lastQrUpdatedAt = 0;
        setStatus("pairing_code");
        logger.info({ pairingPhoneMasked: pairingPhone.slice(-4) }, "pairing code generated");
      } catch (e) {
        logger.error(e, "failed to request pairing code");
      }
    }, 2000);
  }
}

function getGeminiConfig(): { apiKey: string; requestedModel: string; model: string; baseUrl: string } {
  const apiKey = process.env.AI_API_KEY || process.env.GEMINI_API_KEY || process.env.GOOGLE_API_KEY || "";
  const requestedModel = (process.env.AI_MODEL || "gemini-3.5-flash-lite").trim();
  const retiredAliases = new Set([
    "gemini-1.5-flash",
    "gemini-1.5-flash-001",
    "gemini-1.5-flash-002",
    "gemini-1.5-flash-latest",
  ]);
  const model = retiredAliases.has(requestedModel) ? "gemini-3.5-flash-lite" : requestedModel;
  const baseUrl = (process.env.AI_BASE_URL || "https://generativelanguage.googleapis.com/v1beta").replace(/\/+$/, "");
  return { apiKey, requestedModel, model, baseUrl };
}

async function generateAiReply(incomingText: string, from: string, accountId: string): Promise<string> {
  const history = await getLastMessages(accountId, from, 10);
  // The current incoming message is passed separately as the user turn below.
  const previousHistory = history.length > 0 ? history.slice(0, -1) : history;
  const historyText = previousHistory.map(h => {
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

  let systemContext = `Tu es l'assistant WhatsApp professionnel de ${bizName}. Détecte la langue du client et réponds dans la même langue. Sois clair et poli. Mentionne le nom de l'entreprise (${bizName}) quand c'est naturel. Réponds en texte simple adapté à WhatsApp, sans mise en forme markdown (pas d'astérisques, pas de dièses).`;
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
  systemContext += `\n\nHistorique récent de la conversation:\n${historyText || "(aucun)"}`;
  systemContext += `\nSi le client vous salue, accueillez-le brièvement et demandez comment vous pouvez l'aider. S'il vous remercie, répondez simplement et naturellement.`;
  systemContext += `\nSi la conversation est déjà engagée (plusieurs échanges), ne salue pas à chaque message et n'ajoute pas une présentation longue des services à chaque fois : réponds directement. Si une question concerne des prix/tarifs présents dans les infos, donne-les.`;
  systemContext += `\nSi la personne demande une assistance dans nos domaines d'intervention : demande-lui de décrire son problème clairement, puis collecte les informations nécessaires (contexte, détails utiles, urgence, coordonnées si besoin) avant de proposer une suite (devis, prise de contact, rendez-vous).`;
  systemContext += `\nSi la personne veut un rendez-vous pour parler d'un projet : demande la date et l'heure souhaitées, le sujet/projet en bref et ses coordonnées si utiles. Tiens compte des horaires d'ouverture indiqués (si présents) et indique si le créneau semble compatible en général. Précise que la disponibilité est confirmée par l'équipe et que, en cas de plusieurs demandes sur le même créneau, les confirmations se font selon l'ordre de validation (propose des alternatives si besoin). Ne promets jamais un créneau définitif sans confirmation ; propose de prendre note de la demande et de revenir vers elle.`;
  systemContext += `\nSi la personne demande un stage/demande de stage : explique clairement la procédure. Demande-lui d'envoyer les documents suivants : acte de naissance, CV et CIP. Informe-la qu'un paiement de 15000 (montant à préciser selon la devise de l'entreprise si besoin) est requis. Indique qu'elle peut envoyer les documents directement sur WhatsApp ici, ou les déposer sur le site web de l'entreprise si un site est indiqué; si un site web est fourni, mentionne-le.`;
  systemContext += `\nSi tu ne connais pas une réponse ou si la question dépasse les informations disponibles, réponds honnêtement sans inventer en t’aidant des infos disponibles. Précise alors que s’il n’est pas satisfait, il peut écrire "agent" et un membre de l’équipe lui répondra. Continue malgré tout d’aider au mieux.`;

  const { apiKey, requestedModel, model, baseUrl } = getGeminiConfig();
  if (apiKey) {
    const startedAt = Date.now();
    if (model !== requestedModel) {
      logger.warn({ requestedModel, model }, "Deprecated Gemini model replaced automatically");
    }
    logger.info({ model, accountId, messageLength: incomingText.length }, "Gemini request started");
    try {
      const url = `${baseUrl}/models/${encodeURIComponent(model)}:generateContent`;
      const resp = await fetch(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "x-goog-api-key": apiKey,
        },
        signal: AbortSignal.timeout(25000),
        body: JSON.stringify({
          systemInstruction: { parts: [{ text: systemContext }] },
          contents: [{ role: "user", parts: [{ text: incomingText }] }],
        }),
      });
      const data = await resp.json().catch(() => ({})) as any;
      if (!resp.ok) {
        const apiMessage = data?.error?.message || "No error message returned";
        logger.error({
          status: resp.status,
          statusText: resp.statusText,
          model,
          accountId,
          apiMessage,
          elapsedMs: Date.now() - startedAt,
        }, "Gemini API request failed");
      } else {
        const text = data?.candidates?.[0]?.content?.parts?.map((part: any) => part.text || "").join("").trim();
        if (text) {
          logger.info({ model, accountId, elapsedMs: Date.now() - startedAt }, "Gemini reply generated");
          return text;
        }
        const blockReason = data?.promptFeedback?.blockReason || data?.candidates?.[0]?.finishReason || "unknown";
        logger.warn({ model, accountId, blockReason, elapsedMs: Date.now() - startedAt }, "Gemini returned no usable text");
      }
    } catch (e: any) {
      logger.error({
        model,
        accountId,
        errorName: e?.name || "Error",
        errorMessage: e?.message || String(e),
        elapsedMs: Date.now() - startedAt,
      }, "Gemini request could not complete");
    }
  } else {
    logger.error("No Gemini API key configured. Set AI_API_KEY (or GEMINI_API_KEY) in the deployment environment.");
  }

  logger.warn({ accountId }, "Using fallback reply because Gemini is unavailable");
  return `Bonjour, merci de contacter ${bizName}. Je rencontre actuellement un problème technique et ne peux pas répondre précisément à votre demande. Votre message a bien été enregistré ; merci de réessayer un peu plus tard.`;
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
  let greeting = "Bonjour";
  try {
    const tz = config.businessTimezone || "Europe/Paris";
    const hour = Number(new Intl.DateTimeFormat("fr-FR", { timeZone: tz, hour: "2-digit", hour12: false }).formatToParts(new Date()).find(p => p.type === "hour")?.value || "12");
    if (hour < 12) greeting = "Bonjour";
    else if (hour < 18) greeting = "Bon après-midi";
    else greeting = "Bonsoir";
  } catch {}
  let msg = `${greeting} et bienvenue chez ${biz}.\n\n`;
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
    if (ageMs < 20 * 60 * 1000) {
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
    const reply = `Merci pour votre message. ${biz} est actuellement fermé.\nHoraires d'ouverture : ${hours} (${config.businessTimezone || "Africa/Porto-Novo"}).\n\nVous pouvez laisser votre message ici, nous vous répondrons dès la réouverture.`;
    await sock.sendMessage(from, { text: reply });
    await saveMessage(accId, from, "bot", reply);
    logger.info({ from }, "auto-reply sent (out of hours)");
    return;
  }

  const reply = await generateAiReply(text, from, accId);

  await sock.sendMessage(from, { text: reply });
  await saveMessage(accId, from, "bot", reply);
  logger.info({ from }, "auto-reply sent");
}

const app = Fastify({ logger: false });

app.get("/health", async () => ({ ok: true, status: currentStatus }));

app.get("/status", async () => ({
  status: currentStatus,
  hasQr: !!lastQrDataUrl,
  qrUpdatedAt: lastQrUpdatedAt,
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
  lastQrUpdatedAt = 0;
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
  lastQrUpdatedAt = 0;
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
  lastQrUpdatedAt = 0;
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
  lastQrUpdatedAt = 0;
  lastPairingCode = null;
  return { ok: true };
});

app.get("/", async (req, reply) => {
  const html = `<!doctype html>
<html lang="fr">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<meta name="theme-color" content="#f4f7f4"/>
<title>Clair — Configuration WhatsApp</title>
<style>
:root{--ink:#173129;--muted:#74847c;--line:#e4ebe5;--bg:#f4f7f4;--green:#187250;--green2:#105c40;--pale:#eaf4ed;--white:#fff;--warn:#fff7e9;--shadow:0 22px 60px rgba(29,58,43,.09)}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 50% -18%,#e7f1e9 0,transparent 48%),var(--bg);color:var(--ink);font:15px/1.5 Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif;min-height:100vh}button,input,textarea{font:inherit}button{cursor:pointer}
.app{min-height:100vh;display:flex;flex-direction:column}.topbar{height:76px;display:flex;align-items:center;justify-content:space-between;padding:0 clamp(18px,5vw,72px);border-bottom:1px solid rgba(219,229,220,.85);background:rgba(255,255,255,.62);backdrop-filter:blur(14px)}.brand{display:flex;align-items:center;gap:11px}.brandmark{width:38px;height:38px;border-radius:13px;background:var(--green);color:#fff;display:grid;place-items:center;box-shadow:0 5px 14px #18725030}.brandname{font-size:21px;font-weight:850;letter-spacing:-1.1px}.brandname em{color:var(--green);font-style:normal}.branddesc{border-left:1px solid var(--line);padding-left:13px;margin-left:2px;color:var(--muted);font-size:12px}.top-right{display:flex;gap:9px;align-items:center}.secure{font-size:12px;color:var(--muted);display:flex;align-items:center;gap:7px}.secure i{width:8px;height:8px;background:#bdc7c0;border-radius:50%}.secure i.on{background:#21a36a;box-shadow:0 0 0 4px #21a36a1c}.secure i.wait{background:#e5a63c;box-shadow:0 0 0 4px #e5a63c1c}
main{width:min(920px,calc(100% - 36px));margin:42px auto 64px;flex:1}.intro{text-align:center;margin:0 auto 27px}.eyebrow{font-size:10px;letter-spacing:1.8px;font-weight:850;color:var(--green);text-transform:uppercase;margin:0 0 8px}.intro h1{font-size:clamp(25px,4vw,34px);line-height:1.15;letter-spacing:-1.2px;margin:0;font-weight:780}.intro p{color:var(--muted);margin:9px auto 0;max-width:560px;font-size:14px}
.progress{max-width:790px;margin:0 auto 20px;padding:0 10px}.progress-line{height:4px;background:#e2eae3;border-radius:99px;position:relative;margin:0 19px}.progress-fill{height:100%;width:0;background:var(--green);border-radius:99px;transition:width .25s}.progress-list{display:flex;justify-content:space-between;margin-top:-13px;position:relative}.progress-item{display:flex;flex-direction:column;align-items:center;gap:6px;width:68px;color:#9ba8a0;font-size:10px;font-weight:650}.progress-item b{display:grid;place-items:center;width:27px;height:27px;border-radius:50%;border:2px solid #e0e8e1;background:var(--bg);font-size:10px;color:#91a097;transition:.2s}.progress-item.active,.progress-item.done{color:var(--green)}.progress-item.active b,.progress-item.done b{background:var(--green);border-color:var(--green);color:#fff;box-shadow:0 0 0 4px var(--bg)}
.panel{max-width:790px;margin:auto;background:var(--white);border:1px solid #e4ebe5;border-radius:22px;box-shadow:var(--shadow);overflow:hidden}.panel-head{padding:27px 34px 19px;border-bottom:1px solid #edf1ed;display:flex;justify-content:space-between;align-items:flex-start;gap:15px}.panel-head h2{margin:0;font-size:20px;letter-spacing:-.5px}.panel-head p{margin:5px 0 0;font-size:13px;color:var(--muted)}.step-count{white-space:nowrap;border-radius:99px;background:var(--pale);color:var(--green);padding:7px 11px;font-size:11px;font-weight:750}.panel-body{padding:26px 34px 31px}.page{display:none;animation:rise .24s ease}.page.active{display:block}@keyframes rise{from{opacity:.4;transform:translateY(5px)}to{opacity:1;transform:none}}.field-grid{display:grid;grid-template-columns:1fr 1fr;gap:18px 16px}.field-group{min-width:0}.field-group.full{grid-column:1/-1}.field-group label{display:block;font-size:12px;font-weight:720;color:#344b40;margin-bottom:7px}.req{color:#b85442}.field{width:100%;min-height:46px;border:1px solid #dfe7e0;border-radius:11px;background:#fbfcfb;padding:11px 13px;color:var(--ink);outline:none;transition:border-color .16s,box-shadow .16s}.field:focus{border-color:#75aa8c;box-shadow:0 0 0 4px #18725014;background:#fff}.field::placeholder{color:#a4b0a8}.field textarea,.field textarea{resize:vertical}.field-group textarea{min-height:98px}.field-hint{font-size:11px;color:var(--muted);margin:-1px 0 8px}.helptext{font-size:11px;color:var(--muted);margin:8px 0 0}.time-grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}.alert{display:none;background:var(--warn);border:1px solid #f2e3c8;color:#765528;border-radius:10px;padding:10px 13px;margin:0 0 17px;font-size:12px}.page-nav{display:flex;align-items:center;justify-content:space-between;gap:12px;background:#fbfcfb;border-top:1px solid #edf1ed;padding:16px 24px}.btn{min-height:45px;padding:0 18px;border-radius:11px;font-weight:730;border:1px solid transparent;transition:.16s}.btn:hover{transform:translateY(-1px)}.btn-primary{background:var(--green);color:white;box-shadow:0 5px 12px #18725022}.btn-primary:hover{background:var(--green2)}.btn-primary:disabled{opacity:.55;cursor:wait;transform:none}.btn-back{background:#fff;color:#52655a;border-color:#e0e8e1}.btn-back:hover{background:#f2f6f2}.btn-quiet{color:#718078;background:transparent;border:0;font-size:12px}.save-note{font-size:11px;color:#708078;text-align:center;flex:1}
.method-intro{font-size:13px;color:var(--muted);margin:0 0 14px}.method-grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}.method-choice{border:1px solid #dfe7e0;background:#fff;border-radius:14px;padding:16px;display:flex;align-items:flex-start;gap:12px;text-align:left;color:var(--ink);transition:.16s;min-height:116px}.method-choice:hover{border-color:#9bbca4;transform:translateY(-1px)}.method-choice.selected{border:2px solid var(--green);background:#f3f9f4;padding:15px;box-shadow:0 0 0 3px #18725012}.method-icon{display:grid;place-items:center;flex:0 0 37px;height:37px;border-radius:11px;background:var(--pale);color:var(--green);font-size:21px;font-weight:800}.method-copy{flex:1}.method-copy strong{display:block;font-size:13px;margin:1px 0 5px}.method-copy small{display:block;color:var(--muted);font-size:11px;line-height:1.45}.choice-check{display:none;width:20px;height:20px;place-items:center;border-radius:50%;background:var(--green);color:white;font-size:12px}.method-choice.selected .choice-check{display:grid}.qr-display{width:min(300px,100%);height:300px;border:1px solid #e5ece6;border-radius:16px;background:#fff;display:grid;place-items:center;margin:0 auto 17px;padding:14px}.qr-display img{width:100%;height:100%;object-fit:contain;image-rendering:pixelated}.qr-wait{display:flex;flex-direction:column;align-items:center;gap:9px;color:var(--muted);text-align:center;font-size:12px}.qr-wait strong{color:var(--ink);font-size:13px}.qr-wait small{font-size:11px}.spinner{width:25px;height:25px;border:3px solid #e2ece3;border-top-color:var(--green);border-radius:50%;animation:spin .8s linear infinite}@keyframes spin{to{transform:rotate(360deg)}}.mode-instructions{text-align:center;max-width:500px;margin:0 auto 17px}.mode-instructions>strong{font-size:14px}.mode-instructions p{font-size:12px;color:var(--muted);margin:5px 0 0}.mode-instructions b{color:var(--ink)}.connection-mode{display:block}.phone-line{display:flex;gap:10px}.phone-wrap{position:relative;flex:1}.phone-prefix{position:absolute;left:14px;top:12px;color:#839188;font-size:17px}.phone{padding-left:42px}.connection-card{background:#f6faf6;border:1px solid #e6eee7;border-radius:14px;padding:17px;margin-top:19px;display:flex;gap:13px;align-items:flex-start}.connection-icon{flex:0 0 36px;height:36px;border-radius:11px;background:#e5f2e8;color:var(--green);display:grid;place-items:center;font-size:17px}.connection-card b{font-size:13px;display:block}.connection-card p{margin:3px 0 0;color:var(--muted);font-size:11px}.error{color:#b34c3d;font-size:12px;min-height:19px;margin:8px 0 0}.code-box{display:flex;align-items:center;justify-content:space-between;gap:14px;border:1px dashed #98bba3;background:#f0f7f0;border-radius:15px;padding:20px 22px;margin-bottom:20px}.code-label{font-size:10px;letter-spacing:1px;font-weight:800;color:#718478;text-transform:uppercase}.code-value{font-size:28px;line-height:1.2;font-weight:850;letter-spacing:5px;color:var(--green);margin-top:4px}.copy{border:1px solid #d7e3d8;background:white;color:var(--green);font-size:12px;font-weight:700;border-radius:9px;padding:9px 12px}.copy:hover{background:#f4faf4}.instruction-list{display:grid;gap:10px}.instruction{display:flex;align-items:flex-start;gap:12px;padding:12px 13px;border:1px solid #edf1ed;border-radius:11px}.instruction-num{width:23px;height:23px;flex:0 0 23px;display:grid;place-items:center;border-radius:50%;background:var(--pale);color:var(--green);font-size:11px;font-weight:800}.instruction strong{font-size:12px;display:block}.instruction span{display:block;color:var(--muted);font-size:11px;margin-top:2px}.status-inline{font-size:12px;color:var(--muted);display:flex;gap:8px;align-items:center;margin-top:16px}.status-dot{width:8px;height:8px;border-radius:50%;background:#aebbb2}.status-dot.on{background:#23a368}.status-dot.wait{background:#e3a234}.status-inline strong{color:var(--ink)}.finish{text-align:center;padding:10px 8px 14px}.finish-icon{width:56px;height:56px;margin:0 auto 13px;border-radius:18px;background:#e6f4e9;color:var(--green);display:grid;place-items:center;font-size:25px}.finish h3{font-size:18px;margin:0}.finish p{font-size:13px;color:var(--muted);max-width:430px;margin:7px auto 0}
.footer{max-width:790px;margin:14px auto 0;display:flex;justify-content:space-between;align-items:center;color:#95a098;font-size:11px}.footer a{color:#718078;text-decoration:none}.page-help{display:flex;align-items:center;gap:6px}.hidden{display:none!important}
@media(max-width:620px){.topbar{height:64px;padding:0 17px}.branddesc{display:none}.secure{font-size:11px}main{width:calc(100% - 24px);margin:25px auto 36px}.intro{margin-bottom:22px}.intro p{font-size:13px}.progress{padding:0;margin-bottom:14px}.progress-line{margin:0 13px}.progress-item{font-size:9px;width:53px}.progress-item b{width:24px;height:24px}.progress-list{margin-top:-12px}.panel{border-radius:17px}.panel-head{padding:21px 19px 15px}.panel-head h2{font-size:18px}.panel-head p{font-size:12px}.step-count{font-size:10px;padding:6px 8px}.panel-body{padding:21px 19px 23px}.field-grid{grid-template-columns:1fr;gap:14px}.field-group.full{grid-column:auto}.page-nav{padding:12px;gap:8px}.btn{min-height:43px;padding:0 13px;font-size:13px}.save-note{font-size:10px}.method-grid{grid-template-columns:1fr}.method-choice{min-height:0;padding:13px}.method-choice.selected{padding:12px}.phone-line{flex-direction:column}.phone-line .btn-primary{width:100%}.phone{min-height:45px}.code-box{padding:15px;gap:8px}.code-value{font-size:23px;letter-spacing:3px}.copy{padding:8px 9px;font-size:11px}.footer{font-size:10px}.time-grid{gap:10px}}
@media(max-width:370px){.progress-item{width:44px}.progress-item span{font-size:8px}.panel-head{gap:8px}.step-count{max-width:80px;white-space:normal;text-align:center}.save-note{display:none}}
</style>
</head>
<body>
<div class="app">
<header class="topbar"><div class="brand"><div class="brandmark"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M20.5 11.5a8.4 8.4 0 0 1-12.4 7.4L3 20l1.2-4.8A8.5 8.5 0 1 1 20.5 11.5Z"/><path d="M8.5 8.5c.6 2 2.2 3.6 4.2 4.2"/></svg></div><div class="brandname">clair<em>.</em></div><span class="branddesc">Assistant WhatsApp</span></div><div class="top-right"><span class="secure"><i id="liveDot"></i><span id="liveLabel">Hors ligne</span></span></div></header>
<main>
<div class="intro"><p class="eyebrow">Configuration de votre assistant</p><h1>On s’occupe de tout, étape par étape.</h1><p>Quelques informations pour personnaliser les réponses, puis connectez votre WhatsApp.</p></div>
<div class="progress" aria-label="Progression de la configuration"><div class="progress-line"><div class="progress-fill" id="progressFill"></div></div><div class="progress-list"><div class="progress-item active"><b>1</b><span>Entreprise</span></div><div class="progress-item"><b>2</b><span>Services</span></div><div class="progress-item"><b>3</b><span>Horaires</span></div><div class="progress-item"><b>4</b><span>Contact</span></div><div class="progress-item"><b>5</b><span>Choix</span></div><div class="progress-item"><b>6</b><span>Connexion</span></div></div></div>
<section class="panel"><div class="panel-head"><div><h2 id="stepTitle">Parlez-nous de votre entreprise</h2><p id="stepSubtitle">Commençons par les informations essentielles.</p></div><span class="step-count" id="stepCount">1 / 6</span></div><div class="panel-body">
<div class="alert" id="warnBox" role="status"></div>
<div class="page active" data-step="1"><div class="field-grid"><div class="field-group"><label for="ownerFirstName">Prénom du responsable</label><input class="field" id="ownerFirstName" autocomplete="given-name" placeholder="Ex. Jean"/></div><div class="field-group"><label for="ownerLastName">Nom du responsable</label><input class="field" id="ownerLastName" autocomplete="family-name" placeholder="Ex. Dupont"/></div><div class="field-group full"><label for="businessName">Nom de l’entreprise <span class="req">*</span></label><input class="field" id="businessName" placeholder="Ex. Ma Société"/></div><div class="field-group full"><label for="businessDescription">En quelques mots, que faites-vous ?</label><textarea class="field" id="businessDescription" rows="3" placeholder="Présentez votre activité et ce qui la rend unique…"></textarea></div></div></div>
<div class="page" data-step="2"><div class="field-grid"><div class="field-group full"><label for="businessServices">Vos services ou produits</label><textarea class="field" id="businessServices" rows="4" placeholder="Listez ce que vous proposez à vos clients…"></textarea><p class="helptext">Exemple : vente, conseil, livraison, service après-vente.</p></div><div class="field-group full"><label for="businessDoc">Informations utiles pour répondre aux clients <span class="req">*</span></label><p class="field-hint">Ajoutez vos tarifs, conditions, questions fréquentes ou zones desservies.</p><textarea class="field" id="businessDoc" rows="5" placeholder="Tarifs, horaires spéciaux, modalités, FAQ…"></textarea></div></div></div>
<div class="page" data-step="3"><div class="field-grid"><div class="field-group full"><label for="businessHours">Horaires habituels</label><input class="field" id="businessHours" placeholder="Ex. Du lundi au vendredi, de 9 h à 18 h"/></div><div class="field-group full"><label for="businessTimezone">Fuseau horaire</label><input class="field" id="businessTimezone" placeholder="Africa/Porto-Novo"/></div><div class="field-group"><label for="businessOpenTime">Heure d’ouverture</label><input class="field" id="businessOpenTime" type="time" value="09:00"/></div><div class="field-group"><label for="businessCloseTime">Heure de fermeture</label><input class="field" id="businessCloseTime" type="time" value="18:00"/></div></div></div>
<div class="page" data-step="4"><div class="field-grid"><div class="field-group full"><label for="businessAddress">Adresse</label><input class="field" id="businessAddress" autocomplete="street-address" placeholder="Adresse de l’entreprise"/></div><div class="field-group full"><label for="businessWebsite">Site internet</label><input class="field" id="businessWebsite" type="url" placeholder="https://…"/></div><div class="field-group full"><label for="businessPhone">Téléphone de contact</label><input class="field" id="businessPhone" type="tel" placeholder="+33…"/></div></div><div class="connection-card"><div class="connection-icon">i</div><div><b>Ces coordonnées aident vos clients à vous retrouver</b><p>Vous pourrez laisser un champ vide si l’information ne s’applique pas à votre activité.</p></div></div></div>
<div class="page" data-step="5"><p class="method-intro">Choisissez l’option qui vous convient. Les deux méthodes relient le même compte WhatsApp.</p><div class="method-grid"><button type="button" class="method-choice" id="choiceQr" aria-pressed="false" onclick="selectMethod('qr')"><span class="method-icon">▦</span><span class="method-copy"><strong>Scanner un QR code</strong><small>Ouvrez Appareils connectés et scannez le code avec votre téléphone.</small></span><span class="choice-check">✓</span></button><button type="button" class="method-choice" id="choicePairing" aria-pressed="false" onclick="selectMethod('pairing')"><span class="method-icon">#</span><span class="method-copy"><strong>Utiliser un code de jumelage</strong><small>Saisissez votre numéro et entrez le code reçu dans WhatsApp.</small></span><span class="choice-check">✓</span></button></div><div class="field-group hidden" id="pairingPhoneInput"><label for="phone">Numéro WhatsApp de l’entreprise</label><div class="phone-line"><div class="phone-wrap"><span class="phone-prefix">＋</span><input class="field phone" id="phone" type="tel" inputmode="tel" autocomplete="tel" placeholder="33 6 12 34 56 78"/></div></div><p class="helptext">Indicatif du pays et numéro sans « + », par exemple 33612345678.</p></div><p class="error" id="pairingOut" aria-live="polite"></p></div>
<div class="page" data-step="6"><div class="connection-mode hidden" id="qrFlow"><div class="qr-display"><img id="qrImage" class="hidden" alt="QR code de connexion WhatsApp"/><div class="qr-wait" id="qrWaiting"><span class="spinner"></span><strong>Préparation du QR code…</strong><small>Gardez cette page ouverte.</small></div></div><div class="mode-instructions"><strong>Scannez ce code avec WhatsApp</strong><p>Sur votre téléphone : <b>Appareils connectés → Lier un appareil</b>, puis pointez l’appareil photo vers le QR code.</p></div></div><div class="connection-mode hidden" id="pairingFlow"><div id="pendingPairing" class="connection-card"><div class="connection-icon">…</div><div><b>Préparation de votre code</b><p>Gardez cette page ouverte quelques secondes.</p></div></div><div class="code-box hidden" id="codePanel"><div><div class="code-label">Votre code de jumelage</div><div class="code-value" id="codeValue">—</div></div><button class="copy" onclick="copyCode()">Copier le code</button></div><div class="instruction-list"><div class="instruction"><i class="instruction-num">1</i><div><strong>Ouvrez WhatsApp sur votre téléphone</strong><span>Utilisez le compte associé au numéro saisi à l’étape précédente.</span></div></div><div class="instruction"><i class="instruction-num">2</i><div><strong>Allez dans Appareils connectés</strong><span>Sur Android : menu ⋮. Sur iPhone : Réglages.</span></div></div><div class="instruction"><i class="instruction-num">3</i><div><strong>Choisissez « Lier avec un numéro »</strong><span>Saisissez le code affiché ici pour terminer la connexion.</span></div></div></div></div><div class="status-inline"><i class="status-dot" id="statusDot"></i><span id="statusText">Statut : en attente de connexion</span></div><button class="btn btn-back hidden" id="disconnectButton" style="margin-top:12px" onclick="disconnect()">Déconnecter WhatsApp</button></div>
<div class="page hidden" data-step="7"><div class="finish"><div class="finish-icon">✓</div><h3 id="finishTitle">Votre configuration est enregistrée</h3><p id="finishText">Dès que WhatsApp sera connecté, votre assistant sera prêt. Vous pouvez revenir aux étapes précédentes pour modifier vos informations.</p><button class="btn btn-quiet" onclick="goToStep(1)">Revoir mes informations</button></div></div>
</div><div class="page-nav"><button class="btn btn-back" id="backButton" onclick="previousStep()">← Précédent</button><span class="save-note" id="saveNote">Enregistrement automatique à chaque étape</span><button class="btn btn-primary" id="nextButton" onclick="nextStep()">Continuer →</button></div></section>
<div class="footer"><span>Vos informations restent modifiables à tout moment.</span><span class="page-help">Besoin d’aide ? Consultez les étapes ci-dessus.</span></div>
</main>
</div>
<script>
const fields=["ownerFirstName","ownerLastName","businessName","businessDescription","businessServices","businessDoc","businessHours","businessTimezone","businessOpenTime","businessCloseTime","businessAddress","businessWebsite","businessPhone"];
const titles=['Parlez-nous de votre entreprise','Vos services et vos offres','Quand êtes-vous disponible ?','Comment vous contacter ?','Choisissez votre méthode de connexion','Connectez votre compte WhatsApp','Configuration terminée'];
const subtitles=['Commençons par les informations essentielles.','Ajoutez les détails qui aideront votre assistant à répondre.','Indiquez vos heures d’ouverture habituelles.','Ajoutez l’adresse et les coordonnées utiles.','QR code ou code de jumelage : vous choisissez.','Suivez les indications de la méthode choisie.','Votre assistant peut maintenant vous aider.'];
let currentStep=1,latestCode='',pairingStarted=false,connectedNow=false,selectedMethod='',activeMethod='',lastQrVersion=0;
function checkWarn(c){const missing=[];if(!c.businessName||!c.businessName.trim())missing.push('le nom de l’entreprise');if(!c.businessDoc||!c.businessDoc.trim())missing.push('les informations sur vos services et tarifs');const box=document.getElementById('warnBox');if(missing.length){box.style.display='block';box.textContent='Pour des réponses plus précises, pensez à compléter : '+missing.join(' et ')+'.'}else{box.style.display='none';box.textContent=''}}
async function loadConfig(){try{const r=await fetch('/config');const j=await r.json();const c=j.config||{};fields.forEach(f=>{const el=document.getElementById(f);if(el)el.value=c[f]||''});if(!document.getElementById('businessTimezone').value)document.getElementById('businessTimezone').value='Africa/Porto-Novo';if(!document.getElementById('businessOpenTime').value)document.getElementById('businessOpenTime').value='09:00';if(!document.getElementById('businessCloseTime').value)document.getElementById('businessCloseTime').value='18:00';checkWarn(c)}catch(e){console.error(e)}}
async function saveConfig(){const payload={};fields.forEach(f=>payload[f]=document.getElementById(f).value);try{const r=await fetch('/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});const j=await r.json();checkWarn(j.config||payload);return !!j.ok}catch(e){return false}}
function renderStep(){document.querySelectorAll('.page[data-step]').forEach(p=>{const visible=Number(p.dataset.step)===currentStep;p.classList.toggle('active',visible);p.classList.toggle('hidden',!visible)});document.querySelectorAll('.progress-item').forEach((p,i)=>{p.classList.toggle('active',i+1===currentStep);p.classList.toggle('done',i+1<currentStep)});document.getElementById('progressFill').style.width=((currentStep-1)/5*100)+'%';document.getElementById('stepTitle').textContent=titles[currentStep-1];document.getElementById('stepSubtitle').textContent=subtitles[currentStep-1];document.getElementById('stepCount').textContent=currentStep<=6?'Étape '+currentStep+' sur 6':'Terminé';document.getElementById('backButton').classList.toggle('hidden',currentStep===1||currentStep===7);document.getElementById('nextButton').classList.toggle('hidden',currentStep===7);document.getElementById('saveNote').textContent=currentStep===7?'':'Enregistrement automatique à chaque étape';document.getElementById('nextButton').textContent=currentStep===5?(selectedMethod==='qr'?'Générer le QR code →':selectedMethod==='pairing'?'Obtenir le code de jumelage →':'Choisir une méthode'):currentStep===6?'Terminer':'Continuer →';document.querySelector('.intro h1').textContent=currentStep===7?'C’est presque prêt.':'On s’occupe de tout, étape par étape.';document.getElementById('liveLabel').textContent=currentStep===7?'Configuration terminée':document.getElementById('liveLabel').textContent;window.scrollTo({top:0,behavior:'smooth'})}
async function previousStep(){if(currentStep===7){currentStep=6}else if(currentStep>1){currentStep--}renderStep()}
async function nextStep(){const button=document.getElementById('nextButton');button.disabled=true;try{if(currentStep<=4){if(!await saveConfig()){alert('Impossible d’enregistrer vos informations. Réessayez.');return}currentStep++}else if(currentStep===5){if(!await saveConfig()){alert('Impossible d’enregistrer vos informations. Réessayez.');return}if(connectedNow){currentStep=7;renderStep();return}if(!selectedMethod){document.getElementById('pairingOut').textContent='Choisissez une méthode pour continuer.';return}let endpoint='/connect/qr',payload={};if(selectedMethod==='pairing'){const phone=document.getElementById('phone').value.trim();if(phone.replace(/[^0-9]/g,'').length<8){document.getElementById('pairingOut').textContent='Saisissez un numéro complet avec son indicatif pays.';return}endpoint='/connect/pairing';payload={phone}}document.getElementById('pairingOut').textContent=selectedMethod==='qr'?'Génération du QR code…':'Génération du code de jumelage…';const r=await fetch(endpoint,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});const j=await r.json();if(j.error){document.getElementById('pairingOut').textContent=j.error;return}activeMethod=selectedMethod;pairingStarted=true;lastQrVersion=0;document.getElementById('qrImage').classList.add('hidden');document.getElementById('qrWaiting').classList.remove('hidden');document.getElementById('qrFlow').classList.toggle('hidden',activeMethod!=='qr');document.getElementById('pairingFlow').classList.toggle('hidden',activeMethod!=='pairing');currentStep=6;setTimeout(refreshStatus,1200)}else if(currentStep===6){await saveConfig();currentStep=7}renderStep()}catch(e){document.getElementById('pairingOut').textContent='Une erreur est survenue. Vérifiez votre connexion puis réessayez.'}finally{button.disabled=false}}
async function goToStep(n){if(n<1||n>7)return;if(n===6&&!pairingStarted&&currentStep<5)return;currentStep=n;renderStep()}
async function refreshStatus(){try{const r=await fetch('/status');const j=await r.json();const connected=j.status==='connected',busy=j.status==='connecting'||j.status==='pairing_code';connectedNow=connected;const dot=document.getElementById('liveDot');dot.className=connected?'on':busy?'wait':'';document.getElementById('liveLabel').textContent=connected?'WhatsApp connecté':busy?'Connexion en cours':'À connecter';const statusDot=document.getElementById('statusDot');if(statusDot)statusDot.className='status-dot'+(connected?' on':busy?' wait':'');const disconnectButton=document.getElementById('disconnectButton');if(disconnectButton)disconnectButton.classList.toggle('hidden',!connected);const finishTitle=document.getElementById('finishTitle');const finishText=document.getElementById('finishText');if(finishTitle&&finishText){finishTitle.textContent=connected?'WhatsApp est connecté':'Votre configuration est enregistrée';finishText.textContent=connected?'Votre assistant est prêt à répondre selon les informations que vous avez ajoutées.':'Dès que WhatsApp sera connecté, votre assistant sera prêt. Vous pouvez revenir aux étapes précédentes pour modifier vos informations.'}const statusText=document.getElementById('statusText');if(statusText)statusText.textContent=connected?'WhatsApp est connecté. Votre assistant est prêt.':busy?'Connexion en cours…':activeMethod==='qr'?'En attente du scan du QR code':'En attente du code de jumelage';if(j.pairingCode){latestCode=j.pairingCode;document.getElementById('codeValue').textContent=j.pairingCode;document.getElementById('codePanel').classList.remove('hidden');document.getElementById('pendingPairing').classList.add('hidden')}if(j.hasQr&&j.qrUpdatedAt&&j.qrUpdatedAt!==lastQrVersion){lastQrVersion=j.qrUpdatedAt;const image=document.getElementById('qrImage');image.src='/qr.png?v='+j.qrUpdatedAt;image.classList.remove('hidden');document.getElementById('qrWaiting').classList.add('hidden')}if(activeMethod==='qr'&&connected){document.getElementById('qrWaiting').classList.add('hidden');document.getElementById('qrImage').classList.add('hidden')}if(connected){document.getElementById('pendingPairing').classList.add('hidden');document.getElementById('codePanel').classList.add('hidden');if(currentStep===6)document.getElementById('nextButton').textContent='Terminer'}}catch(e){document.getElementById('liveLabel').textContent='Serveur indisponible'}}
function selectMethod(method){selectedMethod=method;document.getElementById('choiceQr').classList.toggle('selected',method==='qr');document.getElementById('choiceQr').setAttribute('aria-pressed',String(method==='qr'));document.getElementById('choicePairing').classList.toggle('selected',method==='pairing');document.getElementById('choicePairing').setAttribute('aria-pressed',String(method==='pairing'));document.getElementById('pairingPhoneInput').classList.toggle('hidden',method!=='pairing');document.getElementById('pairingOut').textContent='';document.getElementById('nextButton').textContent=method==='qr'?'Générer le QR code →':'Obtenir le code de jumelage →'}
async function disconnect(){if(!confirm('Voulez-vous déconnecter ce compte WhatsApp ?'))return;await fetch('/disconnect',{method:'POST'});latestCode='';refreshStatus()}
async function copyCode(){if(!latestCode)return;try{await navigator.clipboard.writeText(latestCode);const b=document.querySelector('.copy');b.textContent='Code copié !';setTimeout(()=>b.textContent='Copier le code',1600)}catch(e){document.getElementById('statusText').textContent='Sélectionnez le code pour le copier.'}}
loadConfig();renderStep();refreshStatus();setInterval(refreshStatus,2500);
</script>
</body>
</html>`;
  reply.type("text/html").send(html);
});

const port = Number(process.env.PORT || 3000);
initDb()
  .then(() => {
    app.listen({ port, host: "0.0.0.0" }).then(() => {
      const ai = getGeminiConfig();
      logger.info({ port, CONFIG_PATH, SESSIONS_DIR, aiConfigured: !!ai.apiKey, aiModel: ai.model }, "HTTP server listening (Postgres)");
    });
  })
  .catch((err) => {
    logger.error(err, "Failed to init DB");
    process.exit(1);
  });
