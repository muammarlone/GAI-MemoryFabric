"""GAI-MemoryFabric — Workflow-scoped fact store for the SVAS fleet.

Each arm deposits structured facts after execution; subsequent arms receive
accumulated context so later stages can build on earlier results.

Endpoints:
  POST   /memory/deposit                   — deposit facts from an arm
  GET    /memory/recall/{workflow_id}      — recall all facts for a workflow
  GET    /memory/recall/{workflow_id}/{arm_key} — recall arm-specific facts
  DELETE /memory/{workflow_id}             — clear workflow memory
  GET    /health                           — Railway health check
"""
from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from contextlib import contextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

logger = logging.getLogger("GAIMemoryFabric")

_DB_PATH = os.getenv("MEMORY_DB_PATH", "/tmp/memory_fabric.db")
_FACT_TTL = int(os.getenv("MEMORY_TTL_SECONDS", str(3 * 3600)))  # 3 h default

# ── Database setup ────────────────────────────────────────────────────────────

def _init_db() -> None:
    with _conn() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS memory_facts (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                workflow_id  TEXT NOT NULL,
                arm_key      TEXT NOT NULL,
                facts_json   TEXT NOT NULL,
                trace_id     TEXT DEFAULT '',
                deposited_at REAL NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_wf  ON memory_facts(workflow_id)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_arm ON memory_facts(workflow_id, arm_key)")


@contextmanager
def _conn():
    db = sqlite3.connect(_DB_PATH, check_same_thread=False)
    db.row_factory = sqlite3.Row
    try:
        yield db
        db.commit()
    finally:
        db.close()


def _purge_expired() -> None:
    cutoff = time.time() - _FACT_TTL
    with _conn() as db:
        db.execute("DELETE FROM memory_facts WHERE deposited_at < ?", (cutoff,))


# ── Models ────────────────────────────────────────────────────────────────────

class DepositRequest(BaseModel):
    workflow_id: str
    arm_key: str
    facts: dict[str, Any]
    trace_id: str = ""


class DepositResponse(BaseModel):
    status: str
    workflow_id: str
    arm_key: str
    fact_count: int


class RecallResponse(BaseModel):
    workflow_id: str
    arm_key: str | None
    entries: list[dict[str, Any]]
    total: int


# ── App ───────────────────────────────────────────────────────────────────────

app = FastAPI(
    title="GAI-MemoryFabric",
    description="Workflow-scoped structured fact store for the SVAS fleet.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_init_db()


@app.get("/health")
def health():
    return {"status": "healthy", "service": "GAI-MemoryFabric", "version": "1.0.0"}


@app.post("/memory/deposit", response_model=DepositResponse)
def deposit(req: DepositRequest):
    """Deposit structured facts from an arm execution."""
    _purge_expired()
    facts_json = json.dumps(req.facts, default=str)
    with _conn() as db:
        db.execute(
            "INSERT INTO memory_facts (workflow_id, arm_key, facts_json, trace_id, deposited_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (req.workflow_id, req.arm_key, facts_json, req.trace_id, time.time()),
        )
    logger.info("Deposited %d facts from %s for workflow %s", len(req.facts), req.arm_key, req.workflow_id)
    return DepositResponse(
        status="deposited",
        workflow_id=req.workflow_id,
        arm_key=req.arm_key,
        fact_count=len(req.facts),
    )


@app.get("/memory/recall/{workflow_id}", response_model=RecallResponse)
def recall_workflow(workflow_id: str):
    """Recall all facts deposited for a workflow across all arms."""
    with _conn() as db:
        rows = db.execute(
            "SELECT arm_key, facts_json, trace_id, deposited_at "
            "FROM memory_facts WHERE workflow_id=? ORDER BY deposited_at ASC",
            (workflow_id,),
        ).fetchall()
    entries = []
    for row in rows:
        entries.append({
            "arm_key":      row["arm_key"],
            "facts":        json.loads(row["facts_json"]),
            "trace_id":     row["trace_id"],
            "deposited_at": row["deposited_at"],
        })
    return RecallResponse(workflow_id=workflow_id, arm_key=None, entries=entries, total=len(entries))


@app.get("/memory/recall/{workflow_id}/{arm_key}", response_model=RecallResponse)
def recall_arm(workflow_id: str, arm_key: str):
    """Recall facts deposited by a specific arm for a workflow."""
    with _conn() as db:
        rows = db.execute(
            "SELECT facts_json, trace_id, deposited_at "
            "FROM memory_facts WHERE workflow_id=? AND arm_key=? ORDER BY deposited_at ASC",
            (workflow_id, arm_key),
        ).fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No memory for workflow={workflow_id} arm={arm_key}")
    entries = [
        {"facts": json.loads(r["facts_json"]), "trace_id": r["trace_id"], "deposited_at": r["deposited_at"]}
        for r in rows
    ]
    return RecallResponse(workflow_id=workflow_id, arm_key=arm_key, entries=entries, total=len(entries))


@app.delete("/memory/{workflow_id}")
def clear_workflow(workflow_id: str):
    """Clear all memory entries for a completed workflow."""
    with _conn() as db:
        result = db.execute("DELETE FROM memory_facts WHERE workflow_id=?", (workflow_id,))
    deleted = result.rowcount
    logger.info("Cleared %d memory entries for workflow %s", deleted, workflow_id)
    return {"status": "cleared", "workflow_id": workflow_id, "deleted": deleted}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8020")))
