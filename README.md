# WA Automation (Baileys) — skeleton

Architecture de base pour connecter un compte **WhatsApp (Business ou classique)** via **Baileys** (QR ou code de jumelage), hébergée par toi. Les réponses IA sont à brancher dans `apps/wa-bot/src/index.ts` (fonction `generateAiReply`).

## Prérequis
- Docker + Docker Compose (recommandé), ou Node.js 20+

## Lancer avec Docker
```bash
docker compose up --build
```
Ouvre ensuite: http://localhost:3000

## Utilisation
1. Sur la page web: renseigne le **profil/entreprise** (et colle un **document complet** avec tarifs si besoin), enregistre.
2. Connecte WhatsApp: **QR** ou **code de jumelage** (numéro international ex: `33612345678`).
3. Réponses auto: par défaut un template utilise tes infos + les 10 derniers messages (contexte). Pour les réponses IA, mets ta clé Google AI Studio dans `AI_API_KEY` et le modèle `gemini-3.5-flash-lite` dans `AI_MODEL` (modèle avec niveau gratuit selon les limites Google) dans `.env`, puis rebuild. Les anciennes valeurs `gemini-1.5-flash` sont automatiquement converties vers ce modèle. La même clé peut être fournie via `GEMINI_API_KEY` ou `GOOGLE_API_KEY`.

> Astuce Docker: tu peux ajouter un `env_file: - .env` dans `docker-compose.yml` pour charger les variables IA.

## Données persistées
- Sessions WhatsApp : volume Docker `wa_data` → `/data/sessions/...`
- Config profil/entreprise : `/data/config.json` (volume `wa_data`)
- Messages/handoffs : **PostgreSQL (Neon)** via `DATABASE_URL` (nettoyage auto des messages > 12h ; 10 derniers utilisés comme contexte)

## Notes
- Solution **non officielle** (Baileys). Usage responsable, évite le spam. Risque de limitation compte selon comportement WhatsApp.
- Le serveur doit rester allumé pour recevoir/répondre (pas de “vérification toutes les X minutes”).

## Dev local (sans Docker)
```bash
npm install
npm run dev
```
(fichiers session dans `apps/wa-bot/data/sessions` par défaut si `SESSIONS_DIR` non défini)
