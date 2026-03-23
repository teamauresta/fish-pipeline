"""
fish-pipeline orchestrator
──────────────────────────
Thin API layer bridging BettaFish (analyse) → MiroFish (predict).
Also serves the unified pipeline UI at /ui.

Auto-configures BettaFish on startup (no manual config form needed).

Endpoints
─────────
GET  /                     – redirect to /ui
GET  /ui                   – unified pipeline UI
GET  /health               – service + upstream health
POST /analyze              – start BettaFish analysis, return job_id
GET  /analyze/{job_id}     – poll status / fetch result
POST /predict              – seed MiroFish from a BettaFish report
GET  /predict/{job_id}     – poll prediction status
POST /pipeline             – analyze then predict (full chain)
GET  /pipeline/{job_id}    – poll pipeline status
GET  /jobs                 – list all jobs
"""

import asyncio
import json
import os
import time
import uuid
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Optional

import httpx
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel
from pydantic_settings import BaseSettings


# ─── Config ─────────────────────────────────────────────────────────────────

class Settings(BaseSettings):
    bettafish_url: str = "http://localhost:8040"
    mirofish_url: str = "http://localhost:8041"
    mirofish_frontend_port: int = 30845
    orchestrator_port: int = 8042
    outputs_dir: str = os.environ.get("OUTPUTS_DIR", "../outputs")

    # LLM — injected from K8s secret
    litellm_api_key: str = ""
    litellm_base_url: str = "http://localhost:8019"
    tavily_api_key: str = ""
    zep_api_key: str = ""

    class Config:
        env_file = ".env"
        extra = "allow"

settings = Settings()
OUTPUTS = Path(settings.outputs_dir)
JOBS_FILE = OUTPUTS / "jobs.json"
OUTPUTS.mkdir(parents=True, exist_ok=True)


# ─── Job store ───────────────────────────────────────────────────────────────

class JobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    DONE    = "done"
    FAILED  = "failed"

def _load_jobs() -> dict:
    if JOBS_FILE.exists():
        return json.loads(JOBS_FILE.read_text())
    return {}

def _save_jobs(jobs: dict):
    JOBS_FILE.write_text(json.dumps(jobs, indent=2))

def _upsert_job(job_id: str, **kwargs):
    jobs = _load_jobs()
    job = jobs.get(job_id, {"id": job_id, "created_at": datetime.utcnow().isoformat()})
    job.update(kwargs)
    job["updated_at"] = datetime.utcnow().isoformat()
    jobs[job_id] = job
    _save_jobs(jobs)
    return job

def _get_job(job_id: str) -> Optional[dict]:
    return _load_jobs().get(job_id)


# ─── FastAPI app ─────────────────────────────────────────────────────────────

app = FastAPI(
    title="fish-pipeline orchestrator",
    description="BettaFish (analyse) → MiroFish (predict) pipeline API",
    version="0.2.0",
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ─── BettaFish auto-config ───────────────────────────────────────────────────

BETTAFISH_CONFIG = {
    # All agents → LiteLLM
    "INSIGHT_ENGINE_API_KEY":       lambda s: s.litellm_api_key,
    "INSIGHT_ENGINE_BASE_URL":      lambda s: s.litellm_base_url,
    "INSIGHT_ENGINE_MODEL_NAME":    lambda s: "qwen3.5-35b",
    "MEDIA_ENGINE_API_KEY":         lambda s: s.litellm_api_key,
    "MEDIA_ENGINE_BASE_URL":        lambda s: s.litellm_base_url,
    "MEDIA_ENGINE_MODEL_NAME":      lambda s: "qwen3.5-35b",  # VL model can't co-exist with QwQ+Qwen3 in 96GB VRAM
    "QUERY_ENGINE_API_KEY":         lambda s: s.litellm_api_key,
    "QUERY_ENGINE_BASE_URL":        lambda s: s.litellm_base_url,
    "QUERY_ENGINE_MODEL_NAME":      lambda s: "qwen3.5-35b",
    "REPORT_ENGINE_API_KEY":        lambda s: s.litellm_api_key,
    "REPORT_ENGINE_BASE_URL":       lambda s: s.litellm_base_url,
    "REPORT_ENGINE_MODEL_NAME":     lambda s: "qwen3.5-35b",
    "FORUM_HOST_API_KEY":           lambda s: s.litellm_api_key,
    "FORUM_HOST_BASE_URL":          lambda s: s.litellm_base_url,
    "FORUM_HOST_MODEL_NAME":        lambda s: "qwen3.5-35b",
    "KEYWORD_OPTIMIZER_API_KEY":    lambda s: s.litellm_api_key,
    "KEYWORD_OPTIMIZER_BASE_URL":   lambda s: s.litellm_base_url,
    "KEYWORD_OPTIMIZER_MODEL_NAME": lambda s: "qwen3.5-35b",
    "TAVILY_API_KEY":               lambda s: s.tavily_api_key,
    "SEARCH_TOOL_TYPE":             lambda s: "AnspireAPI",
}

async def _push_bettafish_config():
    """Push all LLM config to BettaFish on startup so users skip the form."""
    payload = {k: v(settings) for k, v in BETTAFISH_CONFIG.items() if v(settings)}
    for attempt in range(10):
        await asyncio.sleep(5 if attempt else 3)
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.post(f"{settings.bettafish_url}/api/config", json=payload)
                if r.status_code == 200 and r.json().get("success"):
                    print(f"✅ BettaFish config pushed ({len(payload)} keys)")
                    return
        except Exception:
            pass
    print("⚠️  Could not push BettaFish config after 10 attempts")

@app.on_event("startup")
async def on_startup():
    asyncio.create_task(_push_bettafish_config())


# ─── Pipeline UI ─────────────────────────────────────────────────────────────

UI_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Fish Pipeline</title>
<style>
  :root {
    --bg:       #f7f5f2;
    --surface:  #ffffff;
    --border:   #e2ddd8;
    --orange:   #e8613c;
    --orange-d: #c94e2c;
    --text:     #1a1a1a;
    --muted:    #6b6560;
    --green:    #2d9e6b;
    --radius:   6px;
    --mono:     'JetBrains Mono', 'Fira Code', monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; min-height: 100vh; }

  header { background: var(--surface); border-bottom: 1px solid var(--border); padding: 16px 32px; display: flex; align-items: center; gap: 12px; }
  header h1 { font-size: 18px; font-weight: 700; letter-spacing: -0.3px; }
  header span { font-size: 12px; font-family: var(--mono); color: var(--muted); background: var(--bg); padding: 3px 8px; border-radius: 4px; border: 1px solid var(--border); }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); box-shadow: 0 0 6px var(--green); }

  main { max-width: 860px; margin: 0 auto; padding: 40px 24px; }

  .card { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); padding: 28px; margin-bottom: 24px; }
  .card-title { font-size: 13px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted); margin-bottom: 20px; }

  label { display: block; font-size: 13px; font-weight: 500; margin-bottom: 6px; color: var(--text); }
  .hint { font-size: 12px; color: var(--muted); margin-bottom: 10px; }

  textarea, input[type=text], select {
    width: 100%; padding: 10px 12px; border: 1px solid var(--border);
    border-radius: var(--radius); font-size: 14px; background: var(--bg);
    color: var(--text); outline: none; font-family: inherit; transition: border-color .15s;
    resize: vertical;
  }
  textarea:focus, input:focus, select:focus { border-color: var(--orange); }
  textarea { min-height: 80px; }

  .row { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
  @media (max-width: 600px) { .row { grid-template-columns: 1fr; } }

  .btn {
    display: inline-flex; align-items: center; gap: 8px;
    background: var(--orange); color: #fff; border: none; border-radius: var(--radius);
    padding: 11px 24px; font-size: 14px; font-weight: 600; cursor: pointer; transition: background .15s;
  }
  .btn:hover { background: var(--orange-d); }
  .btn:disabled { background: #ccc; cursor: not-allowed; }
  .btn-outline {
    background: transparent; color: var(--orange); border: 1px solid var(--orange);
    padding: 9px 18px; font-size: 13px;
  }
  .btn-outline:hover { background: #fdf1ee; }
  .btn-row { display: flex; gap: 12px; align-items: center; margin-top: 20px; flex-wrap: wrap; }

  /* Progress */
  .progress-card { display: none; }
  .progress-card.active { display: block; }
  .step-list { display: flex; flex-direction: column; gap: 0; }
  .step {
    display: flex; align-items: flex-start; gap: 16px;
    padding: 14px 0; border-bottom: 1px solid var(--border);
    position: relative;
  }
  .step:last-child { border-bottom: none; }
  .step-icon {
    width: 28px; height: 28px; border-radius: 50%; display: flex; align-items: center; justify-content: center;
    font-size: 13px; flex-shrink: 0; border: 2px solid var(--border); background: var(--bg);
    color: var(--muted); font-weight: 700;
  }
  .step.done   .step-icon { background: var(--green);    border-color: var(--green);  color: #fff; }
  .step.active .step-icon { background: var(--orange);   border-color: var(--orange); color: #fff; animation: pulse 1.5s infinite; }
  .step.failed .step-icon { background: #e05c5c; border-color: #e05c5c; color: #fff; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.6} }

  .step-body { flex: 1; }
  .step-label { font-size: 14px; font-weight: 600; }
  .step-sub { font-size: 12px; color: var(--muted); margin-top: 3px; font-family: var(--mono); }

  /* Result */
  .result-card { display: none; }
  .result-card.active { display: block; }
  .result-links { display: flex; gap: 12px; flex-wrap: wrap; margin-top: 16px; }
  .tag { font-size: 11px; font-family: var(--mono); background: var(--bg); border: 1px solid var(--border); padding: 3px 8px; border-radius: 4px; color: var(--muted); }
  .preview { background: var(--bg); border: 1px solid var(--border); border-radius: 4px; padding: 12px; font-size: 12px; font-family: var(--mono); color: var(--muted); margin-top: 12px; max-height: 120px; overflow-y: auto; white-space: pre-wrap; word-break: break-word; }
  .error-box { background: #fff5f5; border: 1px solid #fca5a5; border-radius: 4px; padding: 12px; font-size: 13px; color: #b91c1c; margin-top: 12px; }
  a.link-btn { display: inline-flex; align-items: center; gap: 6px; text-decoration: none; }
</style>
</head>
<body>

<header>
  <div class="dot" id="healthDot" title="Checking services..."></div>
  <h1>🐟 Fish Pipeline</h1>
  <span>BettaFish → MiroFish</span>
</header>

<main>

  <!-- Input card -->
  <div class="card" id="inputCard">
    <div class="card-title">New Pipeline Run</div>

    <label for="query">Analysis Query</label>
    <div class="hint">What topic, brand, or event do you want to analyse?</div>
    <textarea id="query" placeholder="e.g. AI dental technology adoption in Australia — public sentiment and market trends"></textarea>

    <div class="row">
      <div>
        <label for="predGoal" style="margin-top:0">Prediction Goal <span style="font-weight:400;color:var(--muted)">(optional)</span></label>
        <div class="hint">What outcome do you want MiroFish to simulate?</div>
        <input type="text" id="predGoal" placeholder="e.g. How will sentiment shift over next 3 months?">
      </div>
      <div>
        <label for="mode">Mode</label>
        <div class="hint">Run analysis only, or the full chain.</div>
        <select id="mode">
          <option value="pipeline">Full Pipeline (Analyse → Predict)</option>
          <option value="analyze">Analyse Only (BettaFish)</option>
        </select>
      </div>
    </div>

    <div class="btn-row">
      <button class="btn" id="runBtn" onclick="runPipeline()">▶ Run Pipeline</button>
      <button class="btn btn-outline" onclick="checkHealth()">Health Check</button>
    </div>
  </div>

  <!-- Progress card -->
  <div class="card progress-card" id="progressCard">
    <div class="card-title">Running <span id="jobIdTag" class="tag"></span></div>
    <div class="step-list" id="stepList"></div>
  </div>

  <!-- Result card -->
  <div class="card result-card" id="resultCard">
    <div class="card-title" id="resultTitle">Complete</div>
    <div id="resultBody"></div>
  </div>

</main>

<script>
const API = '';  // same origin
let pollInterval = null;
let currentJobId = null;

const STEPS_PIPELINE = [
  { key: 'starting_bettafish',  label: 'Starting BettaFish',      sub: 'Initialising agents...' },
  { key: 'searching',           label: 'Analysing',                sub: 'Agents searching + debating in forum...' },
  { key: 'waiting_for_report',  label: 'Generating Report',        sub: 'ReportAgent assembling HTML report...' },
  { key: 'analyze',             label: 'Analysis Complete',        sub: 'Handing off to MiroFish...' },
  { key: 'create_project',      label: 'Creating MiroFish Project', sub: 'Seeding from BettaFish report...' },
  { key: 'upload_seed',         label: 'Building Knowledge Graph', sub: 'Extracting entities + relationships...' },
  { key: 'build_graph',         label: 'Graph Processing',         sub: 'Running GraphRAG on Zep...' },
  { key: 'create_simulation',   label: 'Creating Simulation',      sub: 'Configuring agent world...' },
  { key: 'prepare_simulation',  label: 'Generating Agent Personas', sub: 'LLM creating agent profiles...' },
  { key: 'waiting_prepare',     label: 'Preparing World',          sub: 'Building parallel digital society...' },
  { key: 'ready_to_run',        label: 'Ready',                    sub: 'Simulation prepared — open MiroFish to run.' },
];

const STEPS_ANALYZE = [
  { key: 'starting_bettafish', label: 'Starting BettaFish',  sub: 'Initialising agents...' },
  { key: 'searching',          label: 'Analysing',            sub: 'Agents searching + forum debate...' },
  { key: 'waiting_for_report', label: 'Generating Report',   sub: 'Assembling HTML report...' },
  { key: 'done',               label: 'Report Ready',         sub: '' },
];

function getSteps() {
  return document.getElementById('mode').value === 'analyze' ? STEPS_ANALYZE : STEPS_PIPELINE;
}

async function runPipeline() {
  const query = document.getElementById('query').value.trim();
  if (!query) { alert('Please enter a query.'); return; }

  const mode      = document.getElementById('mode').value;
  const predGoal  = document.getElementById('predGoal').value.trim();

  document.getElementById('runBtn').disabled = true;
  showProgress();

  const endpoint = mode === 'analyze' ? '/analyze' : '/pipeline';
  const body = mode === 'analyze'
    ? { query }
    : { query, prediction_goal: predGoal };

  const r = await fetch(API + endpoint, {
    method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body)
  });
  const data = await r.json();
  currentJobId = data.job_id;
  document.getElementById('jobIdTag').textContent = currentJobId.slice(0,8) + '...';

  renderSteps('pending', null, mode);
  pollInterval = setInterval(() => pollJob(mode), 4000);
}

async function pollJob(mode) {
  const endpoint = mode === 'analyze' ? `/analyze/${currentJobId}` : `/pipeline/${currentJobId}`;
  try {
    const r = await fetch(API + endpoint);
    const job = await r.json();
    renderSteps(job.status, job.step, mode);

    if (job.status === 'done') {
      clearInterval(pollInterval);
      showResult(job, mode);
    } else if (job.status === 'failed') {
      clearInterval(pollInterval);
      showError(job.error || 'Unknown error');
    }
  } catch(e) { /* network blip */ }
}

function renderSteps(status, currentStep, mode) {
  const steps  = getSteps();
  const list   = document.getElementById('stepList');
  const stepIdx = steps.findIndex(s => s.key === currentStep);

  list.innerHTML = steps.map((s, i) => {
    let cls = '';
    if (status === 'done' || i < stepIdx)            cls = 'done';
    else if (i === stepIdx && status === 'running')  cls = 'active';
    else if (status === 'failed' && i === stepIdx)   cls = 'failed';

    const icon = cls === 'done' ? '✓' : cls === 'failed' ? '✗' : (i+1);
    return `<div class="step ${cls}">
      <div class="step-icon">${icon}</div>
      <div class="step-body">
        <div class="step-label">${s.label}</div>
        ${cls === 'active' ? `<div class="step-sub">${s.sub}</div>` : ''}
      </div>
    </div>`;
  }).join('');
}

function showProgress() {
  document.getElementById('progressCard').classList.add('active');
  document.getElementById('resultCard').classList.remove('active');
}

function showResult(job, mode) {
  const rc   = document.getElementById('resultCard');
  const body = document.getElementById('resultBody');
  rc.classList.add('active');

  if (mode === 'analyze') {
    body.innerHTML = `
      <p style="font-size:14px;color:var(--muted);margin-bottom:12px">BettaFish analysis complete.</p>
      ${job.report_path ? `<div class="tag">${job.report_path}</div>` : ''}
      ${job.report_preview ? `<div class="preview">${escHtml(job.report_preview)}</div>` : ''}
      <div class="btn-row" style="margin-top:16px">
        <button class="btn btn-outline" onclick="promoteToPipeline('${job.id}')">▶ Run MiroFish Prediction</button>
        <button class="btn btn-outline" onclick="resetForm()">New Query</button>
      </div>`;
  } else {
    const miroUrl = `http://${location.hostname}:30845`;
    body.innerHTML = `
      <p style="font-size:14px;color:var(--muted);margin-bottom:12px">Pipeline complete. Simulation is prepared and ready to run.</p>
      <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px">
        ${job.miro_sim_id ? `<span class="tag">sim: ${job.miro_sim_id}</span>` : ''}
        ${job.analyze_job_id ? `<span class="tag">analysis: ${job.analyze_job_id?.slice(0,8)}</span>` : ''}
      </div>
      <div class="btn-row">
        <a href="${miroUrl}" target="_blank" class="btn link-btn">Open MiroFish UI ↗</a>
        <button class="btn btn-outline" onclick="resetForm()">New Query</button>
      </div>
      <p style="font-size:12px;color:var(--muted);margin-top:12px">In MiroFish: find your simulation, press Run, then chat with any agent in the simulated world.</p>`;
  }
}

function showError(msg) {
  const rc = document.getElementById('resultCard');
  rc.classList.add('active');
  document.getElementById('resultBody').innerHTML = `
    <div class="error-box">❌ ${escHtml(msg)}</div>
    <div class="btn-row" style="margin-top:12px">
      <button class="btn btn-outline" onclick="resetForm()">Try Again</button>
    </div>`;
}

async function promoteToPipeline(analyzeJobId) {
  const predGoal = prompt('Prediction goal? (or leave blank)') || '';
  document.getElementById('runBtn').disabled = true;
  showProgress();
  document.getElementById('mode').value = 'pipeline';

  const r = await fetch(API + '/predict', {
    method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ analyze_job_id: analyzeJobId, prediction_goal: predGoal })
  });
  const data = await r.json();
  currentJobId = data.job_id;
  document.getElementById('jobIdTag').textContent = currentJobId.slice(0,8) + '...';
  renderSteps('running', 'create_project', 'pipeline');
  pollInterval = setInterval(() => pollJob('pipeline'), 4000);
}

function resetForm() {
  clearInterval(pollInterval);
  currentJobId = null;
  document.getElementById('runBtn').disabled = false;
  document.getElementById('progressCard').classList.remove('active');
  document.getElementById('resultCard').classList.remove('active');
  document.getElementById('stepList').innerHTML = '';
}

async function checkHealth() {
  const r    = await fetch(API + '/health');
  const data = await r.json();
  const dot  = document.getElementById('healthDot');
  const all  = Object.values(data.services).every(v => v === 'ok');
  dot.style.background = all ? 'var(--green)' : '#e8913c';
  dot.style.boxShadow  = all ? '0 0 6px var(--green)' : '0 0 6px #e8913c';

  const lines = Object.entries(data.services).map(([k,v]) =>
    `${v === 'ok' ? '✅' : '⚠️'} ${k}: ${v}`).join('\\n');
  alert(lines);
}

function escHtml(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

// Auto health check on load
window.addEventListener('load', async () => {
  try {
    const r = await fetch(API + '/health');
    const d = await r.json();
    const dot = document.getElementById('healthDot');
    const ok = Object.values(d.services).every(v => v === 'ok');
    dot.style.background = ok ? 'var(--green)' : '#f59e0b';
    dot.style.boxShadow  = ok ? '0 0 6px var(--green)' : '0 0 6px #f59e0b';
    dot.title = ok ? 'All services healthy' : 'Some services degraded — check health';
  } catch {}
});
</script>
</body>
</html>"""


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse(url="/ui")

@app.get("/ui", response_class=HTMLResponse, include_in_schema=False)
async def ui():
    return HTMLResponse(content=UI_HTML)


# ─── Health ──────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    results = {"orchestrator": "ok"}
    async with httpx.AsyncClient(timeout=5) as client:
        for name, url in [
            ("bettafish", f"{settings.bettafish_url}/api/status"),
            ("mirofish",  f"{settings.mirofish_url}/health"),
        ]:
            try:
                r = await client.get(url)
                results[name] = "ok" if r.status_code < 400 else f"http_{r.status_code}"
            except Exception as e:
                results[name] = f"unreachable"
    overall = "ok" if all(v == "ok" for v in results.values()) else "degraded"
    return {"status": overall, "services": results}


# ─── Pydantic models ─────────────────────────────────────────────────────────

class AnalyzeRequest(BaseModel):
    query: str
    engines: list[str] = ["query", "media"]   # insight excluded — requires private DB
    max_reflections: int = 3

class PredictRequest(BaseModel):
    analyze_job_id: str
    prediction_goal: str = ""
    max_rounds: int = 20
    entity_types: list[str] = []

class PipelineRequest(BaseModel):
    query: str
    prediction_goal: str = ""
    engines: list[str] = ["query", "media"]   # insight excluded — requires private DB
    max_rounds: int = 20


# ─── BettaFish helpers ───────────────────────────────────────────────────────

async def _bf_start_system(client: httpx.AsyncClient) -> bool:
    """
    Start only the agents we need: query + media + forum.
    Deliberately skips InsightEngine — it requires a private PostgreSQL DB
    (placeholder hostname 'your_db_host') which we don't use.
    Using /api/start/<name> per-agent endpoints instead of /api/system/start.
    """
    try:
        # Check if already running — look at per-agent status
        r = await client.get(f"{settings.bettafish_url}/api/status", timeout=10)
        if r.status_code == 200:
            # Response IS the processes dict: {"query": {status, port}, "media": {...}, ...}
            processes = r.json()
            if processes.get("query", {}).get("status") == "running":
                return True  # already up, skip all start calls

        # BettaFish start endpoints are GET (no methods= override in Flask route)
        # Start Forum Engine first
        await client.get(f"{settings.bettafish_url}/api/forum/start", timeout=15)

        # Start Query agent (web search — primary; waits ~15s for Streamlit to be healthy)
        r_q = await client.get(f"{settings.bettafish_url}/api/start/query", timeout=90)

        # Start Media agent (secondary, non-fatal)
        try:
            await client.get(f"{settings.bettafish_url}/api/start/media", timeout=90)
        except Exception:
            pass

        return r_q.status_code == 200

    except Exception as e:
        print(f"BettaFish start error: {e}")
        return False

async def _bf_headless_search(client: httpx.AsyncClient, query: str) -> str:
    """
    POST /api/headless-search — calls QueryEngine directly, writes stubs
    for unavailable engines, then triggers /api/report/generate.
    Returns the headless job_id.
    """
    r = await client.post(
        f"{settings.bettafish_url}/api/headless-search",
        json={"query": query},
        timeout=30,
    )
    data = r.json()
    if not data.get("success"):
        raise RuntimeError(f"headless-search failed: {data}")
    return data["job_id"]

async def _bf_poll_headless(client: httpx.AsyncClient, job_id: str, timeout: int = 900) -> Optional[str]:
    """
    Poll /api/headless-search/<job_id> until report_task_id is available.
    Returns the BettaFish report task_id, or None on timeout/error.
    Phases: queued → searching → writing_stubs → triggering_report → report_generating
    """
    start = time.time()
    while time.time() - start < timeout:
        await asyncio.sleep(15)
        r = await client.get(f"{settings.bettafish_url}/api/headless-search/{job_id}", timeout=10)
        job = r.json()
        phase = job.get("phase", "")
        if phase == "error" or phase == "report_trigger_error":
            raise RuntimeError(f"headless search error: {job.get('error')}")
        if job.get("report_task_id"):
            return job["report_task_id"]
    return None

async def _bf_poll_report(client: httpx.AsyncClient, task_id: str, timeout: int = 600) -> Optional[str]:
    """
    Poll /api/report/progress/<task_id> until completed.
    Returns the HTML content when done, or None on timeout.
    """
    start = time.time()
    while time.time() - start < timeout:
        await asyncio.sleep(15)
        r = await client.get(
            f"{settings.bettafish_url}/api/report/progress/{task_id}",
            timeout=10,
        )
        data = r.json()
        status = data.get("task", {}).get("status") or data.get("status", "")
        if status == "completed":
            # Fetch the actual HTML
            r2 = await client.get(
                f"{settings.bettafish_url}/api/report/result/{task_id}/json",
                timeout=30,
            )
            result = r2.json()
            return result.get("html_content") or result.get("task", {}).get("html_content")
        if status == "error":
            raise RuntimeError(f"report generation error: {data}")
    return None

async def _run_analysis(job_id: str, query: str, engines: list[str]):
    _upsert_job(job_id, status=JobStatus.RUNNING, step="starting_bettafish")
    async with httpx.AsyncClient(timeout=60) as client:
        # ── confirm BettaFish is up ──────────────────────────────────────────
        ok = await _bf_start_system(client)
        if not ok:
            _upsert_job(job_id, status=JobStatus.FAILED, error="BettaFish system failed to start")
            return

        # ── kick off headless search (QueryEngine direct call) ───────────────
        _upsert_job(job_id, step="searching")
        try:
            h_job_id = await _bf_headless_search(client, query)
        except Exception as e:
            _upsert_job(job_id, status=JobStatus.FAILED, error=f"headless search start failed: {e}")
            return

        # ── wait for search + stub write + report trigger ────────────────────
        try:
            report_task_id = await _bf_poll_headless(client, h_job_id, timeout=900)
        except Exception as e:
            _upsert_job(job_id, status=JobStatus.FAILED, error=str(e))
            return

        if not report_task_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Search timed out — no report task created")
            return

        # ── wait for ReportEngine to finish ──────────────────────────────────
        _upsert_job(job_id, step="waiting_for_report")
        try:
            html_content = await _bf_poll_report(client, report_task_id, timeout=600)
        except Exception as e:
            _upsert_job(job_id, status=JobStatus.FAILED, error=str(e))
            return

    if not html_content:
        _upsert_job(job_id, status=JobStatus.FAILED, error="Report not generated within timeout")
        return

    # Save report to shared volume so MiroFish pipeline can access it
    report_path = OUTPUTS / "bettafish" / "reports" / f"report_{job_id[:8]}.html"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(html_content, encoding="utf-8")

    _upsert_job(job_id, status=JobStatus.DONE, step="done",
                report_path=str(report_path),
                report_text=html_content)


# ─── MiroFish helpers ────────────────────────────────────────────────────────

async def _mf_create_project(client, name):
    r = await client.post(f"{settings.mirofish_url}/api/graph/project",
                          json={"name": name, "description": f"fish-pipeline: {name}"}, timeout=30)
    d = r.json()
    return d.get("data", {}).get("project_id") if d.get("success") else None

async def _mf_upload_seed(client, project_id, report_html, prediction_goal):
    import io
    files = {"files": ("bettafish_report.html", io.BytesIO(report_html.encode()), "text/html")}
    r = await client.post(f"{settings.mirofish_url}/api/graph/ontology/generate",
                          files=files, data={"project_id": project_id, "additional_context": prediction_goal},
                          timeout=300)
    return r.json().get("success", False)

async def _mf_build_graph(client, project_id):
    r = await client.post(f"{settings.mirofish_url}/api/graph/build",
                          json={"project_id": project_id}, timeout=30)
    d = r.json()
    return d.get("data", {}).get("task_id") if d.get("success") else None

async def _mf_poll_graph_task(client, task_id, timeout=600):
    start = time.time()
    while time.time() - start < timeout:
        await asyncio.sleep(10)
        r = await client.get(f"{settings.mirofish_url}/api/graph/task/{task_id}", timeout=15)
        d = r.json().get("data", {})
        if d.get("status") == "completed": return d.get("graph_id")
        if d.get("status") == "failed":    return None
    return None

async def _run_prediction(job_id, analyze_job_id, prediction_goal, max_rounds, entity_types):
    src = _get_job(analyze_job_id)
    if not src or src.get("status") != JobStatus.DONE:
        _upsert_job(job_id, status=JobStatus.FAILED, error="Source analysis job not found or not done")
        return
    report_text = src.get("report_text", "")

    async with httpx.AsyncClient(timeout=30) as client:
        _upsert_job(job_id, status=JobStatus.RUNNING, step="create_project")
        project_id = await _mf_create_project(client, f"pipeline_{analyze_job_id[:8]}")
        if not project_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="MiroFish project creation failed"); return

        _upsert_job(job_id, step="upload_seed", miro_project_id=project_id)
        if not await _mf_upload_seed(client, project_id, report_text, prediction_goal):
            _upsert_job(job_id, status=JobStatus.FAILED, error="Seed upload failed"); return

        _upsert_job(job_id, step="build_graph")
        task_id = await _mf_build_graph(client, project_id)
        if not task_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Graph build failed"); return

        graph_id = await _mf_poll_graph_task(client, task_id)
        if not graph_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Graph build timed out"); return

        _upsert_job(job_id, step="create_simulation", miro_graph_id=graph_id)
        r = await client.post(f"{settings.mirofish_url}/api/simulation/create",
                              json={"project_id": project_id, "graph_id": graph_id}, timeout=30)
        sim = r.json()
        if not sim.get("success"):
            _upsert_job(job_id, status=JobStatus.FAILED, error="Simulation creation failed"); return
        sim_id = sim["data"]["simulation_id"]

        _upsert_job(job_id, step="prepare_simulation", miro_sim_id=sim_id)
        r2 = await client.post(f"{settings.mirofish_url}/api/simulation/prepare",
                               json={"simulation_id": sim_id, "entity_types": entity_types or []}, timeout=30)
        prep = r2.json()
        if not prep.get("success"):
            _upsert_job(job_id, status=JobStatus.FAILED, error="Simulation preparation failed"); return

        _upsert_job(job_id, step="waiting_prepare")
        prep_task = prep.get("data", {}).get("task_id")
        if prep_task:
            start = time.time()
            while time.time() - start < 600:
                await asyncio.sleep(10)
                rp = await client.post(f"{settings.mirofish_url}/api/simulation/prepare/status",
                                       json={"task_id": prep_task}, timeout=15)
                ps = rp.json().get("data", {})
                if ps.get("status") == "ready": break
                if ps.get("status") == "failed":
                    _upsert_job(job_id, status=JobStatus.FAILED, error="Prepare failed"); return

    _upsert_job(job_id, status=JobStatus.DONE, step="ready_to_run",
                miro_sim_id=sim_id, miro_project_id=project_id, miro_graph_id=graph_id,
                message=f"Simulation {sim_id} prepared. Open MiroFish UI to run.")


# ─── Routes ──────────────────────────────────────────────────────────────────

@app.post("/analyze")
async def start_analyze(req: AnalyzeRequest, bg: BackgroundTasks):
    job_id = str(uuid.uuid4())
    _upsert_job(job_id, type="analyze", status=JobStatus.PENDING, query=req.query, engines=req.engines)
    bg.add_task(_run_analysis, job_id, req.query, req.engines)
    return {"job_id": job_id, "status": JobStatus.PENDING}

@app.get("/analyze/{job_id}")
async def get_analyze(job_id: str):
    job = _get_job(job_id)
    if not job: raise HTTPException(404, "Job not found")
    safe = {k: v for k, v in job.items() if k != "report_text"}
    if job.get("status") == JobStatus.DONE:
        safe["report_preview"] = (job.get("report_text", "")[:500] + "…")
    return safe

@app.post("/predict")
async def start_predict(req: PredictRequest, bg: BackgroundTasks):
    src = _get_job(req.analyze_job_id)
    if not src: raise HTTPException(404, "Source analyze job not found")
    if src.get("status") != JobStatus.DONE:
        raise HTTPException(400, f"Source job not done: {src.get('status')}")
    job_id = str(uuid.uuid4())
    _upsert_job(job_id, type="predict", status=JobStatus.PENDING,
                analyze_job_id=req.analyze_job_id, prediction_goal=req.prediction_goal)
    bg.add_task(_run_prediction, job_id, req.analyze_job_id,
                req.prediction_goal, req.max_rounds, req.entity_types)
    return {"job_id": job_id, "status": JobStatus.PENDING}

@app.get("/predict/{job_id}")
async def get_predict(job_id: str):
    job = _get_job(job_id)
    if not job: raise HTTPException(404, "Job not found")
    return job

@app.post("/pipeline")
async def start_pipeline(req: PipelineRequest, bg: BackgroundTasks):
    job_id = str(uuid.uuid4())
    _upsert_job(job_id, type="pipeline", status=JobStatus.PENDING,
                query=req.query, prediction_goal=req.prediction_goal)

    async def _run(pid):
        _upsert_job(pid, status=JobStatus.RUNNING, step="starting_bettafish")
        a_id = str(uuid.uuid4())
        _upsert_job(a_id, type="analyze", status=JobStatus.PENDING, query=req.query)
        await _run_analysis(a_id, req.query, req.engines)
        a_job = _get_job(a_id)
        if not a_job or a_job.get("status") != JobStatus.DONE:
            _upsert_job(pid, status=JobStatus.FAILED, error="Analysis step failed", analyze_job_id=a_id); return
        _upsert_job(pid, step="create_project", analyze_job_id=a_id)
        p_id = str(uuid.uuid4())
        await _run_prediction(p_id, a_id, req.prediction_goal, req.max_rounds, [])
        p_job = _get_job(p_id)
        _upsert_job(pid, status=p_job.get("status", JobStatus.FAILED), step="ready_to_run",
                    analyze_job_id=a_id, predict_job_id=p_id,
                    miro_sim_id=p_job.get("miro_sim_id"), message=p_job.get("message"))

    bg.add_task(_run, job_id)
    return {"job_id": job_id, "status": JobStatus.PENDING}

@app.get("/pipeline/{job_id}")
async def get_pipeline(job_id: str):
    job = _get_job(job_id)
    if not job: raise HTTPException(404, "Job not found")
    return job

@app.get("/jobs")
async def list_jobs(limit: int = 20):
    jobs = _load_jobs()
    return {"count": len(jobs), "jobs": sorted(jobs.values(), key=lambda j: j.get("created_at",""), reverse=True)[:limit]}


# ─── Entry point ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=settings.orchestrator_port, reload=False)
