# fish-pipeline

**Status:** ACTIVE  
**Created:** 2026-03-11  
**Author:** 666ghj (BaiFu) — both submodules  
**Purpose:** BettaFish (analyse) → MiroFish (predict) pipeline with thin orchestrator

---

## What It Is

A unified intelligence pipeline that chains:
1. **BettaFish** — multi-agent public opinion + market intelligence analysis (collects from 30+ platforms, runs forum-style agent debate, outputs HTML/PDF report)
2. **MiroFish** — swarm intelligence prediction engine (ingests BettaFish report as seed, builds a parallel digital world of thousands of agents, simulates future trajectories)
3. **Orchestrator** — thin FastAPI bridge managing the two-stage flow

---

## Architecture

```
User query
    ↓
[Orchestrator :8042]  ←→  jobs.json (file store)
    ├── POST /analyze  →  BettaFish :8040
    │                      QueryEngine (web search)
    │                      MediaEngine (video/image)
    │                      InsightEngine (private DB, optional)
    │                      ForumEngine (agent debate)
    │                      ReportEngine → outputs/bettafish/reports/*.html
    │
    └── POST /predict  →  MiroFish backend :8041
                           graph/ontology/generate (seed upload)
                           graph/build (GraphRAG on Zep)
                           simulation/create + prepare
                           → MiroFish UI :3040 (run + chat with agents)
```

---

## Port Allocation

| Service | Port | tmux session |
|---|---|---|
| BettaFish Flask | 8040 | fp-bettafish |
| MiroFish backend | 8041 | fp-mirofish-backend |
| MiroFish frontend | 3040 | fp-mirofish-frontend |
| Orchestrator API | 8042 | fp-orchestrator |

---

## Orchestrator Endpoints

| Method | Path | Description |
|---|---|---|
| GET | /health | service health check |
| POST | /analyze | start BettaFish analysis |
| GET | /analyze/{job_id} | poll analysis status |
| POST | /predict | seed MiroFish from completed analysis |
| GET | /predict/{job_id} | poll prediction status |
| POST | /pipeline | full chain (analyze → predict) |
| GET | /pipeline/{job_id} | poll pipeline status |
| GET | /jobs | list all jobs |

API docs: http://localhost:8042/docs

---

## LLM Routing

All agents routed through **LiteLLM at port 8019** (local router):
- QueryAgent, ReportAgent, ForumEngine, MiroFish → `qwen3-32b`
- InsightAgent (SQL reasoning) → `qwq-32b`
- MediaAgent (video/image) → `qwen2.5-vl-32b`

---

## Setup

```bash
# 1. run setup (installs deps, creates .env)
./scripts/setup.sh

# 2. edit .env — fill in:
#    LITELLM_API_KEY  → from Infisical (LITELLM_MASTER_KEY)
#    TAVILY_API_KEY   → free at https://app.tavily.com
#    ZEP_API_KEY      → free at https://app.getzep.com

# 3. start all services
./scripts/start.sh

# 4. open API docs
open http://localhost:8042/docs
```

---

## Key External Dependencies

| Dependency | Purpose | Notes |
|---|---|---|
| Tavily API | BettaFish web search | Free tier at app.tavily.com |
| Zep Cloud | MiroFish agent memory | Free monthly quota sufficient |
| LiteLLM (port 8019) | All LLM inference | Already running locally |

---

## Directory Structure

```
fish-pipeline/
├── bettafish/          ← git submodule (666ghj/BettaFish)
├── mirofish/           ← git submodule (666ghj/MiroFish)
├── orchestrator/
│   ├── main.py         ← FastAPI pipeline bridge
│   ├── requirements.txt
│   └── Dockerfile
├── outputs/
│   ├── bettafish/reports/   ← generated HTML/PDF reports
│   ├── mirofish/data/       ← simulation data
│   └── orchestrator/        ← job state (jobs.json)
├── scripts/
│   ├── setup.sh
│   ├── start.sh
│   └── stop.sh
├── docker-compose.yml  ← alternative: run everything in Docker
├── .env.example
└── PROJECT.md
```

---

## Progress Log

### 2026-03-11 — Initial build
- Created project structure
- Added BettaFish + MiroFish as git submodules
- Built orchestrator (`orchestrator/main.py`) — FastAPI, async background tasks, file-backed job store
- Mapped all BettaFish API routes: `/api/system/start`, `/api/search`, report polling
- Mapped all MiroFish API routes: graph build → simulation create → prepare → UI for run
- Full LiteLLM routing config in `.env.example`
- `docker-compose.yml` for containerised deploy
- `scripts/setup.sh` + `start.sh` + `stop.sh` for tmux-based local run

**Next Steps:**
- [ ] Obtain Tavily API key + Zep Cloud key (see Setup above)
- [ ] Pull LITELLM_MASTER_KEY from Infisical → add to .env
- [ ] Run `./scripts/setup.sh` to install deps
- [ ] Test BettaFish alone: `./scripts/start.sh` → POST /analyze
- [ ] Test full pipeline: POST /pipeline with a market/opinion query
- [ ] Consider: expose /pipeline via Harbor for client use
- [ ] Consider: Cloudflare tunnel for fish-pipeline orchestrator (port 8042)
