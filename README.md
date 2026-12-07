<div align="center">

<img src="assets/banner.svg" alt="OpenClaw Hub v4 Banner" width="100%" />

<br/>

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![SQLite WAL](https://img.shields.io/badge/SQLite-WAL%20Mode-003B57?style=flat-square&logo=sqlite&logoColor=white)](https://www.sqlite.org/wal.html)
[![Multi-LLM Router](https://img.shields.io/badge/LLM%20Router-Groq%20%7C%20NVIDIA%20%7C%20OpenRouter-10B981?style=flat-square)](scripts/model_router.py)
[![Mission Control SSE](https://img.shields.io/badge/Mission%20Control-SSE%20Real--Time-38BDF8?style=flat-square)](panel/server.py)
[![Zero Secrets](https://img.shields.io/badge/Security-Zero%20Secrets%20Audited-0F172A?style=flat-square)](#security--privacy)
[![License: MIT](https://img.shields.io/badge/License-MIT-64748B?style=flat-square)](LICENSE)

</div>

---

## Overview

**OpenClaw Hub v4** is a local-first, **multi-agent AI orchestration and omnichannel social automation platform** engineered for high-reliability messaging, lead management, automated comment/inbox handling, and real-time operational observability.

Built around a **SQLite WAL event bus**, a **zero-token deterministic guardrail gate**, a **multi-provider LLM router with automatic 429 failover**, a **local multilingual semantic embeddings service**, and a **real-time Server-Sent Events (SSE) Mission Control dashboard**, the system bridges autonomous agent workflows with human-in-the-loop supervision.

---

## System Architecture

<div align="center">
  <img src="assets/architecture.svg" alt="OpenClaw Hub v4 Architecture Diagram" width="100%" />
</div>

### Core Engineering Pillars

| Pillar | Module(s) | Design & Capability |
|---|---|---|
| **Unified Event Bus & Guardrails** | `scripts/agent_bus.py` | Distributed tracing (`trace_id`, `correlation_key`) across all pipelines plus a **zero-token deterministic 9-rule validator** (tone enforcement, anti-AI-slop filtering, URL/phone allowlist, markdown/artifact blocking) before any outbound dispatch. |
| **Idempotent Persistence Core** | `scripts/hub_core.py` | **14-table SQLite WAL schema** (`leads`, `outbox`, `browser_queue`, `faq_cache`, `events`, `bus_events`, `model_usage_stats`, `validation_reports`, `qa_corrections`, `fb_posts`, `fb_comments`, `fb_comment_actions`) with idempotency keys preventing duplicate replies. |
| **Multi-Provider LLM Router** | `scripts/model_router.py` | Intelligent routing and automatic failover across **Groq**, **NVIDIA NIM**, and **OpenRouter**, tracking per-model latency, token usage, consecutive errors, and HTTP 429 cooldown windows. |
| **Local Semantic Embeddings** | `scripts/local_embeddings_server.py` | Self-hosted CPU-threaded embedding server (`paraphrase-multilingual-mpnet-base-v2`) powering semantic FAQ/RAG caching with zero external vector-DB cost. |
| **Dual Omnichannel Pipelines** | `scripts/meta_inbox_scan.py`, `meta_comment_worker.py`, `meta_smart_responder.py`, `meta_qa_auditor.py` | Concurrent Inbox (Messenger/Instagram) and Comment-to-DM pipelines, grounded knowledge retrieval, human-in-the-loop escalation (`MANUAL_REVIEW`), and automated QA post-send audit/repair. |
| **Executive Mission Control UI** | `panel/server.py`, `panel/index.html` | Real-time dashboard over **SSE (`/api/stream`)** featuring vectorized Lucide-style SVG telemetry, live agent status, outbox/lead inspection, and host CPU/RAM/thermal vitals. |
| **Remote Ops via Telegram** | `scripts/telegram_commander.py` | Non-polling Telegram command interface (`setMyCommands`, `ReplyKeyboardMarkup`) for switching operational modes (`24/7`, business hours, manual, paused), triggering scans, and viewing system health. |

---

## Verified Operational Telemetry (Pilot Benchmark)

Measured directly from the local SQLite WAL telemetry database (`openclaw_hub.db`) during pilot operation:

| Metric | Measured Result |
|---|---|
| **Fast-Tier LLM Latency (Groq / NVIDIA)** | **811 ms – 986 ms** avg (`nvidia/nemotron-3.5-lightning`: 811.5 ms; `groq/qwen3.8-27b`: 984.0 ms across 124 calls) |
| **Reasoning-Tier LLM Latency** | **1,396 ms** avg (`groq/openai/gpt-oss-120b`, 29 calls) |
| **Multi-Agent Event Bus Success Rate** | **96.2%** (`410 / 426` traced bus events `ok`; `7,148` total system events logged) |
| **Idempotent Outbox Deduplication** | **135** dispatches managed (`91 SENT`, `19` duplicates blocked via `CANCELLED_ALREADY_SENT`, `21` routed to `MANUAL_REVIEW`) |
| **Pre-Send Guardrail Enforcement** | **100%** policy compliance (`10/11` passed with `100/100`; `1/11` low-score draft at `65/100` automatically blocked & repaired) |
| **Lead & Social Tracking** | **84** leads tracked, **11** posts indexed, **34** public comments classified |

---

## Specialized Agent Roster

OpenClaw Hub coordinates **7 role-isolated agents** with independent configurations and model fallback chains:

1. **`secretario`** — Chief of Staff & central dispatch coordination
2. **`fb_inbox`** — Omnichannel direct-message advisor (Messenger & Instagram Direct)
3. **`fb_comments`** — Public comment triage & 1:1 Private Reply specialist
4. **`reviewer`** — High-context QA auditor & guardrail reviewer
5. **`researcher`** — Knowledge extraction & web context lookup
6. **`developer`** — Automation & script engineering support
7. **`writer`** — Editorial copy & UI/messaging refinement

---

## Repository Structure

```text
openclaw-hub/
├── assets/
│   ├── banner.svg                     # Editorial vector header
│   └── architecture.svg               # System architecture diagram
├── config/
│   └── meta_business.example.json     # Sanitized channel & schedule template
├── panel/
│   ├── server.py                      # Mission Control HTTP + SSE server (:18795)
│   └── index.html                     # Real-time vectorized SVG executive console
├── scripts/
│   ├── hub_core.py                    # SQLite WAL core (14 tables, idempotent outbox)
│   ├── agent_bus.py                   # Distributed trace bus & 9-rule zero-token gate
│   ├── model_router.py                # Multi-provider LLM router + 429 failover
│   ├── local_embeddings_server.py     # Local multilingual embeddings API (:18805)
│   ├── meta_orchestrator.py           # Main multi-pipeline coordinator
│   ├── meta_instant_watcher.py        # Low-latency inbox event detector
│   ├── meta_inbox_scan.py             # Pipeline A: inbox ingestion & lead state
│   ├── meta_comment_worker.py         # Pipeline B: comments + Comment-to-DM worker
│   ├── meta_comments_scan.py          # Comment stream scanner
│   ├── meta_smart_responder.py        # Grounded RAG/KB response synthesizer
│   ├── meta_qa_auditor.py             # Post-send QA audit & repair engine
│   ├── meta_browser_actor.py          # Browser automation worker
│   ├── meta_dom_driver.py             # DOM selector & interaction abstraction
│   ├── meta_human_send.py             # Human-paced message dispatcher
│   ├── meta_comment_send.py           # Comment reply & reaction dispatcher
│   ├── meta_autonomous_engine.py      # Autonomous scheduler entry point
│   ├── meta_control_supervisor.py     # Process health & mode supervisor
│   ├── telegram_commander.py          # Telegram interactive command center
│   ├── openclaw_verify.py             # System health & contract verifier
│   ├── extract_github_skills.py       # Skill synchronization helper
│   └── openclaw_supervisor.sh         # Daemon watchdog script
├── .env.example                       # Environment variable template (no secrets)
├── .gitignore                         # Excludes DBs, leads, logs, tokens & .env
├── requirements.txt                   # Python dependencies
└── LICENSE                            # MIT License
```

---

## Quickstart

```bash
# 1. Clone repository
git clone https://github.com/Tiburonchin/openclaw-hub.git
cd openclaw-hub

# 2. Configure environment variables (never commit .env)
cp .env.example .env
cp config/meta_business.example.json config/meta_business.json

# 3. Install Python dependencies
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 4. (Optional) Start local multilingual embeddings server (:18805)
python3 scripts/local_embeddings_server.py &

# 5. Launch Mission Control Dashboard (:18795)
python3 panel/server.py
# Open http://127.0.0.1:18795/
```

---

## Security & Privacy

- **Zero Secrets in Version Control:** All API keys (`GROQ_API_KEY`, `NVIDIA_API_KEY`, `OPENROUTER_API_KEY`, `TELEGRAM_BOT_TOKEN`), chat IDs, Meta asset IDs, phone numbers, and local databases (`memorias/*.db`, `leads_*`, `logs/`, `sessions/`) are strictly excluded via `.gitignore` and loaded exclusively from environment variables or external user config (`~/.config/openclaw/.env`).
- **Deterministic Pre-Send Safety Gate:** Outbound messages pass through `agent_bus.py` before delivery to enforce allowlisted links, formal tone, zero markdown artifacts, and zero unverified claims.
- **Human-in-the-Loop Escalation:** Complex or sensitive inquiries are automatically routed to `MANUAL_REVIEW` rather than hallucinating responses.

---

## Author

**Edgar Alexis Ramos Trujillo** — Systems Engineering (UNAC) · AI Systems, Multi-Agent Pipelines & Full-Stack Engineering  
[GitHub](https://github.com/Tiburonchin) · [LinkedIn](https://www.linkedin.com/in/edgar-ramos-trujillo-457ba8411)
