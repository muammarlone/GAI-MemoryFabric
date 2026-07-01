"""Tests for GAI-MemoryFabric API endpoints."""

import os
import pytest
from fastapi.testclient import TestClient

# Use in-memory DB for tests
os.environ["MEMORY_DB_PATH"] = ":memory:"

from main import app

client = TestClient(app)


class TestHealth:
    def test_health_ok(self):
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "healthy"


class TestMemoryFacts:
    def test_deposit_and_recall(self):
        workflow_id = "wf_test_001"
        arm_key = "arm_alpha"
        facts = {"result": 42, "confidence": 0.95}

        # Deposit
        resp = client.post("/memory/deposit", json={
            "workflow_id": workflow_id,
            "arm_key": arm_key,
            "facts": facts
        })
        assert resp.status_code == 200
        data = resp.json()
        assert data["workflow_id"] == workflow_id
        assert data["arm_key"] == arm_key

        # Recall all
        resp = client.get(f"/memory/recall/{workflow_id}")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["arm_key"] == arm_key

        # Recall arm-specific
        resp = client.get(f"/memory/recall/{workflow_id}/{arm_key}")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["facts"] == facts

    def test_delete_workflow(self):
        workflow_id = "wf_test_delete"
        client.post("/memory/deposit", json={
            "workflow_id": workflow_id,
            "arm_key": "arm1",
            "facts": {"x": 1}
        })

        resp = client.delete(f"/memory/{workflow_id}")
        assert resp.status_code == 200

        resp = client.get(f"/memory/recall/{workflow_id}")
        assert resp.status_code == 200
        assert resp.json() == []


class TestSessions:
    def test_session_lifecycle(self):
        # Create session
        resp = client.post("/session")
        assert resp.status_code == 200
        session_id = resp.json()["session_id"]
        assert session_id

        # Get session
        resp = client.get(f"/session/{session_id}")
        assert resp.status_code == 200
        assert resp.json()["session_id"] == session_id

        # Link workflow
        workflow_id = "wf_sess_001"
        resp = client.post(f"/session/{session_id}/workflow", json={
            "workflow_id": workflow_id
        })
        assert resp.status_code == 200

        # Deposit to linked workflow
        client.post("/memory/deposit", json={
            "workflow_id": workflow_id,
            "arm_key": "arm1",
            "facts": {"key": "value"}
        })

        # Get session context
        resp = client.get(f"/session/{session_id}/context")
        assert resp.status_code == 200
        context = resp.json()
        assert len(context) == 1

        # Delete session
        resp = client.delete(f"/session/{session_id}")
        assert resp.status_code == 200

        resp = client.get(f"/session/{session_id}")
        assert resp.status_code == 404
