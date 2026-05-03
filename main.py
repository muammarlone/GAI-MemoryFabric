"""GAI-MemoryFabric — Workflow-scoped fact store for the SVAS fleet.

Each arm deposits structured facts after execution; subsequent arms receive
accumulated context so later stages can build on earlier results.

Endpoints:
  POST   /memory/deposit                   — deposit facts from an arm
  GET    /memory/recall/{workflow_id}      — recall all facts for a workflow
  GET    /memory/recall/{workflow_id}/{arm_key} — recall arm-specific facts
  DELETE /memory/{workflow_id}             — clear workflow memory
  GET    /health                           — Railway health check

Session layer (groups related workflow_ids for multi-turn context):
  POST   /session                          — create or get a session
  POST   /session/{session_id}/workflow    — link a workflow to a session
  GET    /session/{session_id}             — get session metadata + linked workflows
  GET    /session/{session_id}/context     — accumulated context across all session workflows
  DELETE /session/{session_id}             — clear session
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
_FACT_TTL = int(os.getenv("MEMORY_TTL_SECONDS", str(3 * 3600)))   # 3 h default
_SESSION_TTL = int(os.getenv("SESSION_TTL_SECONDS", str(24 * 3600)))  # 24 h default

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
        # Session layer
        db.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                session_id   TEXT PRIMARY KEY,
                label        TEXT DEFAULT '',
                created_at   REAL NOT NULL,
                updated_at   REAL NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS session_workflows (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id   TEXT NOT NULL,
                workflow_id  TEXT NOT NULL,
                added_at     REAL NOT NULL,
                UNIQUE(session_id, workflow_id)
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_sw ON session_workflows(session_id)")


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


# ══════════════════════════════════════════════════════════════════════════════
# SESSION LAYER — groups related workflow_ids for multi-turn context
# ══════════════════════════════════════════════════════════════════════════════

import uuid as _uuid_mod


class SessionCreateRequest(BaseModel):
    session_id: str = ""    # omit to auto-generate
    label: str = ""         # optional human label ("fraud detection project")


class SessionResponse(BaseModel):
    session_id: str
    label: str
    created_at: float
    updated_at: float
    workflow_ids: list[str]
    workflow_count: int


class AddWorkflowRequest(BaseModel):
    workflow_id: str


class SessionContextResponse(BaseModel):
    session_id: str
    workflow_ids: list[str]
    context: dict[str, Any]   # aggregated facts from all workflows, keyed by arm


def _purge_expired_sessions() -> None:
    cutoff = time.time() - _SESSION_TTL
    with _conn() as db:
        expired = db.execute(
            "SELECT session_id FROM sessions WHERE updated_at < ?", (cutoff,)
        ).fetchall()
        for row in expired:
            sid = row["session_id"]
            db.execute("DELETE FROM session_workflows WHERE session_id=?", (sid,))
            db.execute("DELETE FROM sessions WHERE session_id=?", (sid,))


@app.post("/session", response_model=SessionResponse)
def create_or_get_session(req: SessionCreateRequest):
    """Create a new session or return an existing one by session_id."""
    _purge_expired_sessions()
    session_id = req.session_id or f"sess-{_uuid_mod.uuid4().hex[:12]}"
    now = time.time()
    with _conn() as db:
        existing = db.execute(
            "SELECT * FROM sessions WHERE session_id=?", (session_id,)
        ).fetchone()
        if existing:
            workflow_ids = [
                r["workflow_id"] for r in db.execute(
                    "SELECT workflow_id FROM session_workflows WHERE session_id=? ORDER BY added_at ASC",
                    (session_id,),
                ).fetchall()
            ]
            return SessionResponse(
                session_id=session_id,
                label=existing["label"],
                created_at=existing["created_at"],
                updated_at=existing["updated_at"],
                workflow_ids=workflow_ids,
                workflow_count=len(workflow_ids),
            )
        db.execute(
            "INSERT INTO sessions (session_id, label, created_at, updated_at) VALUES (?,?,?,?)",
            (session_id, req.label, now, now),
        )
    logger.info("Session created: %s (%s)", session_id, req.label or "unlabeled")
    return SessionResponse(
        session_id=session_id,
        label=req.label,
        created_at=now,
        updated_at=now,
        workflow_ids=[],
        workflow_count=0,
    )


@app.post("/session/{session_id}/workflow", response_model=SessionResponse)
def add_workflow_to_session(session_id: str, req: AddWorkflowRequest):
    """Link a workflow_id to a session. Creates session if it doesn't exist."""
    now = time.time()
    with _conn() as db:
        db.execute(
            "INSERT OR IGNORE INTO sessions (session_id, label, created_at, updated_at) VALUES (?,?,?,?)",
            (session_id, "", now, now),
        )
        db.execute(
            "INSERT OR IGNORE INTO session_workflows (session_id, workflow_id, added_at) VALUES (?,?,?)",
            (session_id, req.workflow_id, now),
        )
        db.execute(
            "UPDATE sessions SET updated_at=? WHERE session_id=?",
            (now, session_id),
        )
        row = db.execute("SELECT * FROM sessions WHERE session_id=?", (session_id,)).fetchone()
        workflow_ids = [
            r["workflow_id"] for r in db.execute(
                "SELECT workflow_id FROM session_workflows WHERE session_id=? ORDER BY added_at ASC",
                (session_id,),
            ).fetchall()
        ]
    logger.info("Workflow %s added to session %s", req.workflow_id, session_id)
    return SessionResponse(
        session_id=session_id,
        label=row["label"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        workflow_ids=workflow_ids,
        workflow_count=len(workflow_ids),
    )


@app.get("/session/{session_id}", response_model=SessionResponse)
def get_session(session_id: str):
    """Get session metadata and linked workflow_ids."""
    with _conn() as db:
        row = db.execute("SELECT * FROM sessions WHERE session_id=?", (session_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Session '{session_id}' not found")
        workflow_ids = [
            r["workflow_id"] for r in db.execute(
                "SELECT workflow_id FROM session_workflows WHERE session_id=? ORDER BY added_at ASC",
                (session_id,),
            ).fetchall()
        ]
    return SessionResponse(
        session_id=session_id,
        label=row["label"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        workflow_ids=workflow_ids,
        workflow_count=len(workflow_ids),
    )


@app.get("/session/{session_id}/context", response_model=SessionContextResponse)
def get_session_context(session_id: str):
    """
    Aggregate all memory facts from all workflows in a session.

    Returns a context dict keyed by arm_key → latest facts dict.
    Later workflows override earlier ones for the same arm.
    Use this as the starting context for a new workflow in the session.
    """
    with _conn() as db:
        row = db.execute("SELECT * FROM sessions WHERE session_id=?", (session_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Session '{session_id}' not found")
        workflow_ids = [
            r["workflow_id"] for r in db.execute(
                "SELECT workflow_id FROM session_workflows WHERE session_id=? ORDER BY added_at ASC",
                (session_id,),
            ).fetchall()
        ]
        # Aggregate: collect all arm facts across all workflows in chronological order
        # Later entries win for the same arm key
        if not workflow_ids:
            return SessionContextResponse(session_id=session_id, workflow_ids=[], context={})

        placeholders = ",".join("?" * len(workflow_ids))
        rows = db.execute(
            f"SELECT arm_key, facts_json, deposited_at FROM memory_facts "
            f"WHERE workflow_id IN ({placeholders}) ORDER BY deposited_at ASC",
            workflow_ids,
        ).fetchall()

    context: dict[str, Any] = {}
    for row in rows:
        arm_key = row["arm_key"]
        facts = json.loads(row["facts_json"])
        # Merge: new facts for same arm extend/override prior facts
        if arm_key not in context:
            context[arm_key] = {}
        context[arm_key].update(facts)

    return SessionContextResponse(
        session_id=session_id,
        workflow_ids=workflow_ids,
        context=context,
    )


@app.delete("/session/{session_id}")
def clear_session(session_id: str):
    """Clear a session and optionally its linked workflow memories."""
    with _conn() as db:
        db.execute("DELETE FROM session_workflows WHERE session_id=?", (session_id,))
        result = db.execute("DELETE FROM sessions WHERE session_id=?", (session_id,))
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail=f"Session '{session_id}' not found")
    logger.info("Session %s cleared", session_id)
    return {"status": "cleared", "session_id": session_id}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8020")))
