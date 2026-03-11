"""
fish-pipeline orchestrator
──────────────────────────
Thin API layer bridging BettaFish (analyse) → MiroFish (predict).

Endpoints
─────────
GET  /health                   – service + upstream health
POST /analyze                  – start BettaFish analysis, return job_id
GET  /analyze/{job_id}         – poll status / fetch result
POST /predict                  – seed MiroFish from a BettaFish report
GET  /predict/{job_id}         – poll prediction status
POST /pipeline                 – analyze then predict (full chain)
GET  /pipeline/{job_id}        – poll pipeline status
GET  /jobs                     – list all jobs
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
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from pydantic_settings import BaseSettings


# ─── Config ─────────────────────────────────────────────────────────────────

class Settings(BaseSettings):
    bettafish_url: str = "http://localhost:8040"
    mirofish_url: str = "http://localhost:8041"
    orchestrator_port: int = 8042
    outputs_dir: str = "/app/outputs"

    class Config:
        env_file = ".env"
        extra = "allow"

settings = Settings()
OUTPUTS = Path(settings.outputs_dir)
JOBS_FILE = OUTPUTS / "jobs.json"
OUTPUTS.mkdir(parents=True, exist_ok=True)


# ─── Job store (file-backed, lightweight) ────────────────────────────────────

class JobStatus(str, Enum):
    PENDING   = "pending"
    RUNNING   = "running"
    DONE      = "done"
    FAILED    = "failed"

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
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─── Health ──────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    results = {"orchestrator": "ok"}
    async with httpx.AsyncClient(timeout=5) as client:
        for name, url in [
            ("bettafish",       f"{settings.bettafish_url}/api/status"),
            ("mirofish",        f"{settings.mirofish_url}/health"),
        ]:
            try:
                r = await client.get(url)
                results[name] = "ok" if r.status_code < 400 else f"http_{r.status_code}"
            except Exception as e:
                results[name] = f"unreachable: {e}"
    overall = "ok" if all(v == "ok" for v in results.values()) else "degraded"
    return {"status": overall, "services": results}


# ─── Pydantic models ─────────────────────────────────────────────────────────

class AnalyzeRequest(BaseModel):
    query: str
    engines: list[str] = ["query", "media"]   # insight requires private DB
    max_reflections: int = 3

class PredictRequest(BaseModel):
    analyze_job_id: str                         # source: BettaFish report
    prediction_goal: str = ""                   # natural language prediction goal
    max_rounds: int = 20                        # simulation rounds (keep low first)
    entity_types: list[str] = []               # filter entity types (empty = all)

class PipelineRequest(BaseModel):
    query: str
    prediction_goal: str = ""
    engines: list[str] = ["query", "media"]
    max_rounds: int = 20


# ─── BettaFish helpers ───────────────────────────────────────────────────────

async def _bf_start_system(client: httpx.AsyncClient) -> bool:
    """Start BettaFish system components if not already running."""
    try:
        r = await client.get(f"{settings.bettafish_url}/api/system/status", timeout=10)
        state = r.json()
        if state.get("started"):
            return True
        r2 = await client.post(f"{settings.bettafish_url}/api/system/start", timeout=60)
        return r2.json().get("success", False)
    except Exception as e:
        return False

async def _bf_run_search(client: httpx.AsyncClient, query: str) -> dict:
    """Dispatch search to BettaFish running agents."""
    r = await client.post(
        f"{settings.bettafish_url}/api/search",
        json={"query": query},
        timeout=300,
    )
    return r.json()

async def _bf_latest_report() -> Optional[Path]:
    """Return path to the most recently generated BettaFish HTML report."""
    reports_dir = OUTPUTS / "bettafish" / "reports"
    reports = sorted(reports_dir.glob("*.html"), key=lambda p: p.stat().st_mtime, reverse=True)
    return reports[0] if reports else None

async def _run_analysis(job_id: str, query: str, engines: list[str]):
    """Background task: drive BettaFish from start → report."""
    _upsert_job(job_id, status=JobStatus.RUNNING, step="starting_bettafish")
    async with httpx.AsyncClient(timeout=30) as client:
        # 1. ensure system is up
        ok = await _bf_start_system(client)
        if not ok:
            _upsert_job(job_id, status=JobStatus.FAILED, error="BettaFish system failed to start")
            return

        # 2. fire the search query
        _upsert_job(job_id, step="searching")
        try:
            result = await _bf_run_search(client, query)
        except Exception as e:
            _upsert_job(job_id, status=JobStatus.FAILED, error=str(e))
            return

    # 3. poll for report file (BettaFish writes async to disk)
    _upsert_job(job_id, step="waiting_for_report")
    start = time.time()
    report_path = None
    while time.time() - start < 600:   # 10-min timeout
        await asyncio.sleep(10)
        report_path = await _bf_latest_report()
        if report_path:
            break

    if not report_path:
        _upsert_job(job_id, status=JobStatus.FAILED, error="Report not generated within timeout")
        return

    _upsert_job(
        job_id,
        status=JobStatus.DONE,
        step="done",
        report_path=str(report_path),
        report_text=report_path.read_text(encoding="utf-8"),
    )


# ─── MiroFish helpers ────────────────────────────────────────────────────────

async def _mf_create_project(client: httpx.AsyncClient, name: str) -> Optional[str]:
    """Create a MiroFish project, return project_id."""
    r = await client.post(
        f"{settings.mirofish_url}/api/graph/project",
        json={"name": name, "description": f"fish-pipeline auto: {name}"},
        timeout=30,
    )
    data = r.json()
    return data.get("data", {}).get("project_id") if data.get("success") else None

async def _mf_upload_seed(client: httpx.AsyncClient, project_id: str, report_html: str,
                           prediction_goal: str) -> bool:
    """Upload BettaFish report HTML as seed file + generate ontology."""
    import io
    files = {"files": ("bettafish_report.html", io.BytesIO(report_html.encode()), "text/html")}
    data  = {"project_id": project_id, "additional_context": prediction_goal or ""}
    r = await client.post(
        f"{settings.mirofish_url}/api/graph/ontology/generate",
        files=files, data=data, timeout=300,
    )
    return r.json().get("success", False)

async def _mf_build_graph(client: httpx.AsyncClient, project_id: str) -> Optional[str]:
    """Trigger graph build, return task_id."""
    r = await client.post(
        f"{settings.mirofish_url}/api/graph/build",
        json={"project_id": project_id},
        timeout=30,
    )
    data = r.json()
    return data.get("data", {}).get("task_id") if data.get("success") else None

async def _mf_poll_graph_task(client: httpx.AsyncClient, task_id: str,
                               timeout: int = 600) -> Optional[str]:
    """Poll graph build task until done, return graph_id."""
    start = time.time()
    while time.time() - start < timeout:
        await asyncio.sleep(10)
        r = await client.get(f"{settings.mirofish_url}/api/graph/task/{task_id}", timeout=15)
        d = r.json().get("data", {})
        if d.get("status") == "completed":
            return d.get("graph_id")
        if d.get("status") == "failed":
            return None
    return None

async def _run_prediction(job_id: str, analyze_job_id: str, prediction_goal: str,
                           max_rounds: int, entity_types: list[str]):
    """Background task: drive MiroFish seed → simulation → report."""
    # get source report
    src = _get_job(analyze_job_id)
    if not src or src.get("status") != JobStatus.DONE:
        _upsert_job(job_id, status=JobStatus.FAILED, error="Source analysis job not found or not done")
        return
    report_text = src.get("report_text", "")
    if not report_text:
        _upsert_job(job_id, status=JobStatus.FAILED, error="Source report text is empty")
        return

    async with httpx.AsyncClient(timeout=30) as client:
        # 1. create project
        _upsert_job(job_id, status=JobStatus.RUNNING, step="create_project")
        project_id = await _mf_create_project(client, f"pipeline_{analyze_job_id[:8]}")
        if not project_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="MiroFish project creation failed")
            return

        # 2. upload seed + ontology
        _upsert_job(job_id, step="upload_seed", miro_project_id=project_id)
        ok = await _mf_upload_seed(client, project_id, report_text, prediction_goal)
        if not ok:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Seed upload / ontology generation failed")
            return

        # 3. build graph
        _upsert_job(job_id, step="build_graph")
        task_id = await _mf_build_graph(client, project_id)
        if not task_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Graph build task creation failed")
            return

        graph_id = await _mf_poll_graph_task(client, task_id)
        if not graph_id:
            _upsert_job(job_id, status=JobStatus.FAILED, error="Graph build timed out or failed")
            return

        # 4. create simulation
        _upsert_job(job_id, step="create_simulation", miro_graph_id=graph_id)
        r = await client.post(
            f"{settings.mirofish_url}/api/simulation/create",
            json={"project_id": project_id, "graph_id": graph_id},
            timeout=30,
        )
        sim_data = r.json()
        if not sim_data.get("success"):
            _upsert_job(job_id, status=JobStatus.FAILED, error="Simulation creation failed")
            return
        sim_id = sim_data["data"]["simulation_id"]

        # 5. prepare simulation (generates agent profiles, sim config)
        _upsert_job(job_id, step="prepare_simulation", miro_sim_id=sim_id)
        r2 = await client.post(
            f"{settings.mirofish_url}/api/simulation/prepare",
            json={"simulation_id": sim_id, "entity_types": entity_types or []},
            timeout=30,
        )
        prep = r2.json()
        if not prep.get("success"):
            _upsert_job(job_id, status=JobStatus.FAILED, error="Simulation preparation failed")
            return

        # 6. poll prepare status
        _upsert_job(job_id, step="waiting_prepare")
        prep_task_id = prep.get("data", {}).get("task_id")
        if prep_task_id:
            start = time.time()
            while time.time() - start < 600:
                await asyncio.sleep(10)
                rp = await client.post(
                    f"{settings.mirofish_url}/api/simulation/prepare/status",
                    json={"task_id": prep_task_id}, timeout=15,
                )
                ps = rp.json().get("data", {})
                if ps.get("status") == "ready":
                    break
                if ps.get("status") == "failed":
                    _upsert_job(job_id, status=JobStatus.FAILED, error="Simulation prepare failed")
                    return

    _upsert_job(
        job_id,
        status=JobStatus.DONE,
        step="ready_to_run",
        miro_sim_id=sim_id,
        miro_project_id=project_id,
        miro_graph_id=graph_id,
        mirofish_ui=f"http://localhost:{os.getenv('MIROFISH_FRONTEND_PORT', 3040)}",
        message=(
            "Simulation prepared. Open MiroFish UI to run the simulation and chat with agents. "
            f"Simulation ID: {sim_id}"
        ),
    )


# ─── Routes ──────────────────────────────────────────────────────────────────

@app.post("/analyze")
async def start_analyze(req: AnalyzeRequest, bg: BackgroundTasks):
    """Start a BettaFish analysis. Returns job_id to poll."""
    job_id = str(uuid.uuid4())
    _upsert_job(job_id, type="analyze", status=JobStatus.PENDING, query=req.query, engines=req.engines)
    bg.add_task(_run_analysis, job_id, req.query, req.engines)
    return {"job_id": job_id, "status": JobStatus.PENDING}


@app.get("/analyze/{job_id}")
async def get_analyze(job_id: str):
    job = _get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    # Don't return full HTML in poll responses (can be large)
    safe = {k: v for k, v in job.items() if k != "report_text"}
    if job.get("status") == JobStatus.DONE:
        safe["report_preview"] = (job.get("report_text", "")[:500] + "…")
    return safe


@app.post("/predict")
async def start_predict(req: PredictRequest, bg: BackgroundTasks):
    """Seed MiroFish from a completed BettaFish job. Returns job_id."""
    src = _get_job(req.analyze_job_id)
    if not src:
        raise HTTPException(status_code=404, detail="Source analyze job not found")
    if src.get("status") != JobStatus.DONE:
        raise HTTPException(status_code=400, detail=f"Source job status: {src.get('status')} — must be done")
    job_id = str(uuid.uuid4())
    _upsert_job(
        job_id, type="predict", status=JobStatus.PENDING,
        analyze_job_id=req.analyze_job_id,
        prediction_goal=req.prediction_goal,
        max_rounds=req.max_rounds,
    )
    bg.add_task(_run_prediction, job_id, req.analyze_job_id,
                req.prediction_goal, req.max_rounds, req.entity_types)
    return {"job_id": job_id, "status": JobStatus.PENDING}


@app.get("/predict/{job_id}")
async def get_predict(job_id: str):
    job = _get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.post("/pipeline")
async def start_pipeline(req: PipelineRequest, bg: BackgroundTasks):
    """
    Full pipeline: analyze → predict in sequence.
    Returns pipeline job_id. Poll /pipeline/{job_id}.
    """
    job_id = str(uuid.uuid4())
    _upsert_job(
        job_id, type="pipeline", status=JobStatus.PENDING,
        query=req.query, prediction_goal=req.prediction_goal,
    )

    async def _run_pipeline(pid: str):
        _upsert_job(pid, status=JobStatus.RUNNING, step="analyze")
        # 1. run analysis
        a_id = str(uuid.uuid4())
        _upsert_job(a_id, type="analyze", status=JobStatus.PENDING, query=req.query, engines=req.engines)
        await _run_analysis(a_id, req.query, req.engines)
        a_job = _get_job(a_id)
        if not a_job or a_job.get("status") != JobStatus.DONE:
            _upsert_job(pid, status=JobStatus.FAILED, analyze_job_id=a_id,
                        error="Analysis step failed")
            return
        _upsert_job(pid, step="predict", analyze_job_id=a_id)
        # 2. run prediction
        p_id = str(uuid.uuid4())
        _upsert_job(p_id, type="predict", status=JobStatus.PENDING,
                    analyze_job_id=a_id, prediction_goal=req.prediction_goal)
        await _run_prediction(p_id, a_id, req.prediction_goal, req.max_rounds, [])
        p_job = _get_job(p_id)
        _upsert_job(
            pid,
            status=p_job.get("status", JobStatus.FAILED),
            step="done",
            analyze_job_id=a_id,
            predict_job_id=p_id,
            miro_sim_id=p_job.get("miro_sim_id"),
            mirofish_ui=p_job.get("mirofish_ui"),
            message=p_job.get("message"),
        )

    bg.add_task(_run_pipeline, job_id)
    return {"job_id": job_id, "status": JobStatus.PENDING}


@app.get("/pipeline/{job_id}")
async def get_pipeline(job_id: str):
    job = _get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/jobs")
async def list_jobs(limit: int = 20):
    jobs = _load_jobs()
    sorted_jobs = sorted(jobs.values(), key=lambda j: j.get("created_at", ""), reverse=True)
    return {"count": len(sorted_jobs), "jobs": sorted_jobs[:limit]}


# ─── Entry point ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=settings.orchestrator_port, reload=False)
