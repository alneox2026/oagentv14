from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from common.schemas import AgentConfig, ThreadLifecycleRequest, ThreadLifecycleResponse
from common.session_turn_claims import FirestoreSessionTurnClaims
from services.agent_gateway_v3.app.api import routes_threads
from services.agent_gateway_v3.app.core.errors import ApiError
from services.agent_gateway_v3.app.main import app
from services.agent_gateway_v3.app.services.request_context import RequestContext
from services.agent_gateway_v3.app.services.thread_lifecycle_service import (
    ThreadLifecycleService,
)
from services.agent_gateway_v3.app.services.thread_repository import ThreadRepository


client = TestClient(app)


class FakeThreadLifecycleService:
    async def archive_thread(
        self,
        *,
        request_context,
        agent_config,
        thread_id,
        user_id,
        payload,
    ):
        return ThreadLifecycleResponse(
            ok=True,
            agent_id=agent_config.agent_id,
            thread_id=thread_id,
            status="archived",
            runtime_session_status="active",
        )

    async def delete_thread(
        self,
        *,
        request_context,
        agent_config,
        thread_id,
        user_id,
        payload,
    ):
        return ThreadLifecycleResponse(
            ok=True,
            agent_id=agent_config.agent_id,
            thread_id=thread_id,
            status="deleted",
            runtime_session_status="delete_pending",
        )


async def _fake_authenticate_request(request) -> str:
    return "user-test"


async def _fake_get_thread_lifecycle_service() -> FakeThreadLifecycleService:
    return FakeThreadLifecycleService()


def test_archive_thread_returns_structured_success(monkeypatch) -> None:
    monkeypatch.setattr(routes_threads, "authenticate_request", _fake_authenticate_request)
    monkeypatch.setattr(
        routes_threads,
        "get_thread_lifecycle_service",
        _fake_get_thread_lifecycle_service,
    )

    response = client.post(
        "/v1/agents/openai_managed_agent/threads/thread-fake/archive",
        json={"reason": "user_action"},
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["ok"] is True
    assert payload["thread_id"] == "thread-fake"
    assert payload["status"] == "archived"


def test_delete_thread_returns_structured_success(monkeypatch) -> None:
    monkeypatch.setattr(routes_threads, "authenticate_request", _fake_authenticate_request)
    monkeypatch.setattr(
        routes_threads,
        "get_thread_lifecycle_service",
        _fake_get_thread_lifecycle_service,
    )

    response = client.post(
        "/v1/agents/openai_managed_agent/threads/thread-fake/delete",
        json={"reason": "user_action"},
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["ok"] is True
    assert payload["thread_id"] == "thread-fake"
    assert payload["status"] == "deleted"
    assert payload["runtime_session_status"] == "delete_pending"


@pytest.mark.anyio
async def test_archive_and_delete_reject_active_session_claim() -> None:
    session_id = "sess-active"
    claim_id = FirestoreSessionTurnClaims.document_id(session_id)
    documents = {
        ("threads_test", "thread-active"): {
            "uid": "user-test",
            "agent_id": "openai_managed_agent",
            "session_id": session_id,
            "status": "active",
            "runtime_session_status": "active",
        },
        ("claims_test", claim_id): {
            "claim_id": claim_id,
            "session_id": session_id,
            "turn_id": "turn-in-flight",
            "state": "active",
            "created_at": datetime.now(timezone.utc),
        },
    }

    class FakeSnap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class FakeDocRef:
        def __init__(self, col_name, doc_id):
            self._col = col_name
            self.id = doc_id

        def get(self):
            return FakeSnap(self.id, documents.get((self._col, self.id)))

    class FakeCollection:
        def __init__(self, col_name):
            self._col = col_name

        def document(self, doc_id):
            return FakeDocRef(self._col, doc_id)

    class FakeClient:
        def collection(self, col_name):
            return FakeCollection(col_name)

    from services.agent_gateway_v3.app.core.config import get_settings

    settings = get_settings()
    service = ThreadLifecycleService(
        thread_repository=ThreadRepository(),
        firestore_client_factory=lambda: FakeClient(),
    )
    # Point claim check at our test fixture claims collection by ensuring claim doc id matches settings.
    documents[(settings.session_turn_claims_collection, claim_id)] = documents.pop(
        ("claims_test", claim_id)
    )
    documents[(settings.threads_collection, "thread-active")] = documents[
        ("threads_test", "thread-active")
    ]
    agent_cfg = AgentConfig(
        agent_id="openai_managed_agent",
        backend="openai_managed",
        remote_agent_id="agent_test123",
    )
    req_ctx = RequestContext(
        request_id="req-1",
        turn_id="turn-lifecycle",
        started_at=datetime.now(timezone.utc),
        agent_id="openai_managed_agent",
    )

    for op in (service.archive_thread, service.delete_thread):
        with pytest.raises(ApiError) as exc_info:
            await op(
                request_context=req_ctx,
                agent_config=agent_cfg,
                thread_id="thread-active",
                user_id="user-test",
                payload=ThreadLifecycleRequest(reason="user_action"),
            )
        assert exc_info.value.status_code == 409
        assert exc_info.value.code == "session_turn_in_progress"
