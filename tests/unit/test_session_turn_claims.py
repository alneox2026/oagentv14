from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib

import pytest

from common.session_turn_claims import (
    FirestoreSessionTurnClaims,
    SessionTurnClaimError,
    billing_reconciliation_shard,
)


class Snapshot:
    def __init__(self, reference, data):
        self.id = reference.id
        self._data = data
        self.exists = data is not None

    def to_dict(self):
        return dict(self._data) if self._data is not None else None


class DocumentReference:
    def __init__(self, client, collection, document_id):
        self.client = client
        self.collection = collection
        self.id = document_id

    def get(self):
        return Snapshot(self, self.client.documents.get((self.collection, self.id)))


class CollectionReference:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    def document(self, document_id):
        return DocumentReference(self.client, self.name, document_id)


class Transaction:
    def __init__(self, client):
        self.client = client
        self._read_only = False
        self._max_attempts = 5
        self._id = "fake-transaction"
        self._writes = []

    def _clean_up(self):
        self._writes = []

    def _begin(self, retry_id=None):
        return None

    def _commit(self):
        for operation, reference, data in self._writes:
            key = (reference.collection, reference.id)
            if operation == "set":
                self.client.documents[key] = dict(data)
            elif operation == "update":
                self.client.documents.setdefault(key, {}).update(data)
            elif operation == "create":
                if key in self.client.documents:
                    raise AssertionError(f"Duplicate test document: {key}")
                self.client.documents[key] = dict(data)
            elif operation == "delete":
                self.client.documents.pop(key, None)

    def _rollback(self):
        self._writes = []

    def get(self, reference):
        return reference.get()

    def set(self, reference, data, merge=False):
        self._writes.append(("set", reference, data))

    def update(self, reference, data):
        self._writes.append(("update", reference, data))

    def create(self, reference, data):
        self._writes.append(("create", reference, data))

    def delete(self, reference):
        self._writes.append(("delete", reference, None))


class FirestoreClient:
    def __init__(self):
        self.documents = {}

    def collection(self, name):
        return CollectionReference(self, name)

    def transaction(self):
        return Transaction(self)


def test_two_gateway_repositories_cannot_claim_same_openai_session_concurrently():
    client = FirestoreClient()
    thread = {
        "uid": "user-1",
        "agent_id": "agent-1",
        "session_id": "session-1",
    }
    client.documents[("threads", "thread-1")] = thread
    arguments = {
        "thread_id": "thread-1",
        "session_id": "session-1",
        "owner_uid": "user-1",
        "agent_id": "agent-1",
        "request_id": "request-1",
        "input_sha256": hashlib.sha256(b"hello").hexdigest(),
        "billing_enabled": True,
        "persistence_enabled": True,
        "model": "gpt-6-luna",
        "pricing_version": "rate-card-v1",
        "pricing_snapshot": {"model": "gpt-6-luna", "pricing_version": "rate-card-v1"},
        "minimum_balance_nanos": 50_000_000,
        "lease_seconds": 900,
    }
    first_gateway = FirestoreSessionTurnClaims(
        claims_collection="claims",
        threads_collection="threads",
        reservations_collection="intents",
    )
    second_gateway = FirestoreSessionTurnClaims(
        claims_collection="claims",
        threads_collection="threads",
        reservations_collection="intents",
    )

    first_gateway.acquire(client, turn_id="turn-1", **arguments)

    with pytest.raises(SessionTurnClaimError) as exc_info:
        second_gateway.acquire(
            client,
            turn_id="turn-2",
            **{**arguments, "request_id": "request-2"},
        )

    assert exc_info.value.code == "session_turn_in_progress"
    assert len(
        [key for key in client.documents if key[0] == "claims"]
    ) == 1


def test_acquire_creates_atomic_intent_and_releases_expired_unsubmitted() -> None:
    client = FirestoreClient()
    client.documents[("threads", "thread-1")] = {
        "uid": "user-1",
        "agent_id": "agent-1",
        "session_id": "session-1",
    }
    claims = FirestoreSessionTurnClaims(
        claims_collection="claims",
        threads_collection="threads",
        reservations_collection="intents",
        reconciliation_shard_count=10,
    )
    base_args = {
        "thread_id": "thread-1",
        "session_id": "session-1",
        "owner_uid": "user-1",
        "agent_id": "agent-1",
        "request_id": "request-1",
        "input_sha256": hashlib.sha256(b"hello").hexdigest(),
        "billing_enabled": True,
        "persistence_enabled": True,
        "model": "gpt-6-luna",
        "pricing_version": "rate-card-v1",
        "pricing_snapshot": {"model": "gpt-6-luna", "pricing_version": "rate-card-v1"},
        "minimum_balance_nanos": 50_000_000,
        "lease_seconds": 900,
        "intent_retention_seconds": 3600,
        "intent_recovery_start_seconds": 120,
        "create_intent": True,
    }
    first = claims.acquire(client, turn_id="turn-1", **base_args)
    assert first["intent_created"] is True
    assert first["prior_provider_turn_id"] is None
    assert ("intents", "turn-1") in client.documents
    assert client.documents[("intents", "turn-1")]["reconciliation_shard"] == billing_reconciliation_shard(
        "session-1", "turn-1", 10
    )

    # Simulate an expired, unsubmitted lease; second caller must get recovery_pending, not steal lock.
    claim_doc = client.documents[("claims", first["claim_id"])]
    claim_doc["lease_expires_at"] = datetime.now(timezone.utc) - timedelta(seconds=5)
    with pytest.raises(SessionTurnClaimError) as exc_info:
        claims.acquire(
            client,
            turn_id="turn-2",
            **{**base_args, "request_id": "request-2"},
        )
    assert exc_info.value.code == "session_turn_recovery_pending"

    released = claims.release_expired_unsubmitted(
        client,
        claim_id=first["claim_id"],
        claim_token=first["claim_token"],
    )
    assert released is True
    assert client.documents[("claims", first["claim_id"])]["state"] == "not_submitted"

    second = claims.acquire(
        client,
        turn_id="turn-2",
        **{**base_args, "request_id": "request-2"},
    )
    assert second["intent_created"] is True

    # Marking provider turn completed updates the thread's prior provider turn marker.
    claims.associate_provider_turn(
        client,
        claim_id=second["claim_id"],
        session_id="session-1",
        turn_id="turn-2",
        claim_token=second["claim_token"],
        provider_turn_id="prov-turn-2",
        owner_uid="user-1",
        request_id="request-2",
        terminal=True,
        terminal_status="agent.session.turn.completed",
    )
    third = claims.acquire(
        client,
        turn_id="turn-3",
        **{**base_args, "request_id": "request-3"},
    )
    assert third["prior_provider_turn_id"] == "prov-turn-2"
    assert billing_reconciliation_shard("session-1", "turn-a", 5) == billing_reconciliation_shard(
        "session-1", "turn-b", 5
    )

