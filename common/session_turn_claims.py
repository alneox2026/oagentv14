"""Firestore transactions for serializing inputs to one OpenAI session."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any
from uuid import uuid4

from common.firestore import get_transaction_document_snapshot


class SessionTurnClaimError(RuntimeError):
    """A fail-closed session-claim conflict suitable for an HTTP 409 response."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.details = details or {}


class FirestoreSessionTurnClaims:
    """Serialize provider inputs by OpenAI session, across gateway instances.

    Claim document IDs are hashes of provider session IDs, so duplicate local
    thread records for one OpenAI session still contend on the same Firestore
    document. Expired claims remain blocking until recovery proves a terminal
    provider turn or a request that was never submitted.
    """

    def __init__(
        self,
        *,
        claims_collection: str,
        threads_collection: str,
        reservations_collection: str,
        reconciliation_shard_count: int = 32,
    ) -> None:
        self._claims_collection = claims_collection
        self._threads_collection = threads_collection
        self._reservations_collection = reservations_collection
        self._reconciliation_shard_count = max(1, int(reconciliation_shard_count))

    @staticmethod
    def document_id(session_id: str) -> str:
        return hashlib.sha256(session_id.encode("utf-8")).hexdigest()

    @staticmethod
    def provider_attribution_document_id(provider_turn_id: str) -> str:
        digest = hashlib.sha256(provider_turn_id.encode("utf-8")).hexdigest()
        return f"provider-{digest}"

    def acquire(
        self,
        client: Any,
        *,
        thread_id: str,
        session_id: str,
        owner_uid: str,
        agent_id: str,
        turn_id: str,
        request_id: str,
        input_sha256: str,
        billing_enabled: bool,
        persistence_enabled: bool,
        model: str,
        pricing_version: str,
        pricing_snapshot: dict[str, Any],
        minimum_balance_nanos: int,
        lease_seconds: int,
        intent_retention_seconds: int | None = None,
        intent_recovery_start_seconds: int | None = None,
        create_intent: bool = False,
    ) -> dict[str, Any]:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        token = uuid4().hex
        duration = max(1, int(lease_seconds))
        expires_at = now + timedelta(seconds=duration)
        retention_seconds = max(1, int(intent_retention_seconds or 604800))
        recovery_start_seconds = max(1, int(intent_recovery_start_seconds or duration))
        shard_id = billing_reconciliation_shard(
            session_id, turn_id, self._reconciliation_shard_count
        )
        thread_ref = client.collection(self._threads_collection).document(thread_id)
        claim_ref = client.collection(self._claims_collection).document(
            self.document_id(session_id)
        )
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            thread_snapshot = get_transaction_document_snapshot(transaction, thread_ref)
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            if not thread_snapshot.exists:
                raise SessionTurnClaimError(
                    "thread_not_found",
                    "The conversation could not be locked because its server-owned thread record is missing.",
                    {"thread_id": thread_id},
                )
            thread = thread_snapshot.to_dict() or {}
            if (
                thread.get("uid") != owner_uid
                or thread.get("agent_id") != agent_id
                or thread.get("session_id") != session_id
            ):
                raise SessionTurnClaimError(
                    "session_claim_identity_mismatch",
                    "The session claim did not match the server-owned thread identity.",
                )

            intent = intent_snapshot.to_dict() or {}
            if intent_snapshot.exists:
                expected_identity = {
                    "owner_uid": owner_uid,
                    "billing_subject_id": owner_uid,
                    "agent_id": agent_id,
                    "session_id": session_id,
                    "thread_id": thread_id,
                    "input_sha256": input_sha256,
                }
                if create_intent:
                    expected_identity.update(
                        {
                            "turn_id": turn_id,
                            "idempotency_key": turn_id,
                            "pricing_model": model,
                            "pricing_version": pricing_version,
                            "pricing_snapshot": pricing_snapshot,
                        }
                    )
                if any(intent.get(key) != value for key, value in expected_identity.items()):
                    raise SessionTurnClaimError(
                        "turn_intent_identity_mismatch",
                        "The turn intent did not match this session request.",
                    )
                intent_state = str(intent.get("turn_intent_state") or "created")
                if intent_state == "completed":
                    raise SessionTurnClaimError(
                        "turn_already_completed",
                        "This idempotent turn has already completed.",
                    )
                if (
                    intent.get("provider_submission_accepted") is True
                    or intent.get("provider_submission_outcome_unknown") is True
                    or intent_state in {"submitted", "submission_started", "outcome_unknown"}
                ):
                    raise SessionTurnClaimError(
                        "turn_recovery_pending",
                        "This turn may already have reached OpenAI and is still being recovered.",
                    )

            existing = claim_snapshot.to_dict() or {}
            if claim_snapshot.exists and existing.get("state") == "active":
                expires = _as_utc_or_none(existing.get("lease_expires_at"))
                if expires is not None and expires <= now:
                    raise SessionTurnClaimError(
                        "session_turn_recovery_pending",
                        "A previous turn is being recovered for this conversation. Retry after recovery completes.",
                        {"retry_after_seconds": duration},
                    )
                remaining = (
                    max(1, int((expires - now).total_seconds()))
                    if expires is not None
                    else duration
                )
                raise SessionTurnClaimError(
                    "session_turn_in_progress",
                    "This conversation already has an active turn. Retry after it completes.",
                    {"retry_after_seconds": remaining},
                )

            intent_created = False
            if create_intent and billing_enabled:
                if intent_snapshot.exists:
                    if str(intent.get("turn_intent_state") or "") == "not_submitted":
                        transaction.update(
                            intent_ref,
                            {
                                "reconciliation_shard": shard_id,
                                "status": "turn_intent_pending",
                                "turn_intent_state": "created",
                                "provider_submission_accepted": False,
                                "request_id": request_id,
                                "created_at": now,
                                "turn_created_at": now,
                                "submission_started_at": now,
                                "usage_reconciliation_status": "pending",
                                "usage_reconciliation_attempt_count": 0,
                                "usage_reconciliation_started_at": now,
                                "usage_reconciliation_deadline_at": now
                                + timedelta(seconds=retention_seconds),
                                "usage_reconciliation_next_attempt_at": now
                                + timedelta(seconds=recovery_start_seconds),
                                "updated_at": now,
                            },
                        )
                    intent_created = True
                else:
                    transaction.create(
                        intent_ref,
                        {
                            "schema_version": 1,
                            "turn_intent_version": 1,
                            "reservation_id": turn_id,
                            "turn_id": turn_id,
                            "reconciliation_shard": shard_id,
                            "idempotency_key": turn_id,
                            "request_id": request_id,
                            "agent_id": agent_id,
                            "pricing_model": model,
                            "pricing_version": pricing_version,
                            "pricing_snapshot": pricing_snapshot,
                            "session_id": session_id,
                            "thread_id": thread_id,
                            "owner_uid": owner_uid,
                            "billing_subject_id": owner_uid,
                            "input_sha256": input_sha256,
                            "currency": "USD",
                            "reserved_amount_nanos": 0,
                            "minimum_balance_nanos": max(0, int(minimum_balance_nanos)),
                            "authorization_mode": "minimum_balance_check",
                            "status": "turn_intent_pending",
                            "turn_intent_state": "created",
                            "provider_submission_accepted": False,
                            "created_at": now,
                            "submission_started_at": now,
                            "turn_created_at": now,
                            "updated_at": now,
                            "usage_reconciliation_status": "pending",
                            "usage_reconciliation_attempt_count": 0,
                            "usage_reconciliation_started_at": now,
                            "usage_reconciliation_deadline_at": now
                            + timedelta(seconds=retention_seconds),
                            "usage_reconciliation_next_attempt_at": now
                            + timedelta(seconds=recovery_start_seconds),
                            "usage_recovery_hold_registered": False,
                        },
                    )
                    intent_created = True

            prior_provider_turn_id = (
                str(existing.get("provider_turn_id") or "").strip() or None
                if claim_snapshot.exists and existing.get("state") == "completed"
                else None
            )

            claim = {
                "version": 1,
                "claim_id": claim_ref.id,
                "state": "active",
                "local_turn_id": turn_id,
                "reconciliation_shard": shard_id,
                "claim_token": token,
                "owner_uid": owner_uid,
                "agent_id": agent_id,
                "thread_id": thread_id,
                "session_id": session_id,
                "request_id": request_id,
                # The local turn ID is also the exact Idempotency-Key sent to
                # OpenAI, but persist it under its own name for audit/recovery.
                "idempotency_key": turn_id,
                "input_sha256": input_sha256,
                "billing_enabled": bool(billing_enabled),
                "persistence_enabled": bool(persistence_enabled),
                "pricing_model": model,
                "pricing_version": pricing_version,
                "pricing_snapshot": pricing_snapshot,
                "minimum_balance_nanos": max(0, int(minimum_balance_nanos)),
                "provider_submission_started": False,
                "provider_submission_accepted": False,
                "provider_submission_outcome_unknown": False,
                "provider_turn_id": None,
                "claimed_at": now,
                "lease_seconds": duration,
                "lease_expires_at": expires_at,
                "recovery_attempt_count": 0,
            }
            transaction.set(claim_ref, claim)
            return {
                "claim_id": claim_ref.id,
                "claim_token": token,
                "lease_expires_at": expires_at,
                "intent_created": intent_created,
                "prior_provider_turn_id": prior_provider_turn_id,
            }

        return operation(transaction)

    def mark_submission_started(
        self, client: Any, *, session_id: str, turn_id: str, claim_token: str
    ) -> None:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(
            self.document_id(session_id)
        )
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            self._require_active_claim(claim, turn_id, claim_token)
            expires_at = now + timedelta(seconds=max(1, int(claim.get("lease_seconds") or 900)))
            transaction.update(
                claim_ref,
                {
                    "provider_submission_started": True,
                    "provider_submission_started_at": claim.get(
                        "provider_submission_started_at"
                    )
                    or now,
                    "lease_expires_at": expires_at,
                    "updated_at": now,
                },
            )
            if intent_snapshot.exists:
                transaction.update(
                    intent_ref,
                    {
                        "turn_intent_state": "submission_started",
                        "provider_submission_started": True,
                        "provider_submission_started_at": intent_snapshot.to_dict().get(
                            "provider_submission_started_at"
                        )
                        or now,
                        "session_turn_claim_id": claim_ref.id,
                        "session_turn_claim_token": claim_token,
                        "session_turn_claim_state": "active",
                        "session_turn_claim_lease_expires_at": expires_at,
                        "updated_at": now,
                    },
                )

        operation(transaction)

    def mark_submitted(
        self, client: Any, *, session_id: str, turn_id: str, claim_token: str
    ) -> None:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(
            self.document_id(session_id)
        )
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            self._require_active_claim(claim, turn_id, claim_token)
            transaction.update(
                claim_ref,
                {
                    "provider_submission_accepted": True,
                    "provider_submission_accepted_at": claim.get(
                        "provider_submission_accepted_at"
                    )
                    or now,
                    "updated_at": now,
                },
            )
            if intent_snapshot.exists:
                intent = intent_snapshot.to_dict() or {}
                transaction.update(
                    intent_ref,
                    {
                        "turn_intent_state": "submitted",
                        "provider_submission_accepted": True,
                        "submitted_at": intent.get("submitted_at") or now,
                        "session_turn_claim_state": "active",
                        "session_turn_claim_lease_expires_at": claim.get(
                            "lease_expires_at"
                        ),
                        "usage_reconciliation_next_attempt_at": claim.get(
                            "lease_expires_at"
                        ),
                        "updated_at": now,
                    },
                )

        operation(transaction)

    def mark_outcome_unknown(
        self,
        client: Any,
        *,
        session_id: str,
        turn_id: str,
        claim_token: str,
        reason: str,
        retry_after_seconds: int,
    ) -> None:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        retry_at = now + timedelta(seconds=max(1, int(retry_after_seconds)))
        claim_ref = client.collection(self._claims_collection).document(
            self.document_id(session_id)
        )
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            self._require_active_claim(claim, turn_id, claim_token)
            duration = max(1, int(claim.get("lease_seconds") or 900))
            expires_at = max(
                retry_at,
                now + timedelta(seconds=duration),
            )
            transaction.update(
                claim_ref,
                {
                    "provider_submission_outcome_unknown": True,
                    "provider_submission_accepted": True,
                    "outcome_unknown_at": now,
                    "outcome_unknown_reason": reason[:160],
                    "lease_expires_at": expires_at,
                    "updated_at": now,
                },
            )
            if intent_snapshot.exists:
                transaction.update(
                    intent_ref,
                    {
                        "turn_intent_state": "outcome_unknown",
                        "provider_submission_outcome_unknown": True,
                        "provider_submission_accepted": True,
                        "outcome_unknown_at": now,
                        "outcome_unknown_reason": reason[:160],
                        "session_turn_claim_state": "active",
                        "session_turn_claim_lease_expires_at": expires_at,
                        "usage_reconciliation_next_attempt_at": retry_at,
                        "updated_at": now,
                    },
                )

        operation(transaction)

    def release_not_submitted(
        self,
        client: Any,
        *,
        session_id: str,
        turn_id: str,
        claim_token: str,
        reason: str,
    ) -> bool:
        """Release only when the caller has proof the provider rejected/no request."""
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(
            self.document_id(session_id)
        )
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            if not claim_snapshot.exists:
                return False
            if claim.get("state") != "active" or claim.get("local_turn_id") != turn_id:
                return False
            if claim.get("claim_token") != claim_token:
                return False
            if (
                claim.get("provider_submission_accepted") is True
                or claim.get("provider_submission_outcome_unknown") is True
            ):
                raise SessionTurnClaimError(
                    "session_turn_outcome_unknown",
                    "OpenAI may have accepted this turn, so its session claim must remain until recovery confirms completion.",
                )
            released_claim = {
                **claim,
                "state": "not_submitted",
                "released_at": now,
                "release_reason": reason[:160],
                "lease_expires_at": None,
            }
            transaction.set(claim_ref, released_claim)
            if intent_snapshot.exists:
                intent = intent_snapshot.to_dict() or {}
                if (
                    intent.get("provider_submission_accepted") is True
                    or intent.get("provider_submission_outcome_unknown") is True
                ):
                    raise SessionTurnClaimError(
                        "session_turn_outcome_unknown",
                        "OpenAI may have accepted this turn, so its session claim must remain until recovery confirms completion.",
                    )
                transaction.update(
                    intent_ref,
                    {
                        "turn_intent_state": "not_submitted",
                        "provider_submission_accepted": False,
                        "not_submitted_at": now,
                        "not_submitted_reason": reason[:160],
                        "session_turn_claim_state": "not_submitted",
                        "session_turn_claim_lease_expires_at": None,
                        "usage_reconciliation_status": "not_required",
                        "usage_reconciliation_next_attempt_at": None,
                        "updated_at": now,
                    },
                )
            return True

        return operation(transaction)

    def release_expired_unsubmitted(
        self, client: Any, *, claim_id: str, claim_token: str
    ) -> bool:
        """Release an expired claim only if no provider submission was started."""
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(claim_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            claim = claim_snapshot.to_dict() or {}
            if claim.get("state") != "active" or claim.get("claim_token") != claim_token:
                return False
            expires = _as_utc_or_none(claim.get("lease_expires_at"))
            if expires is None or expires > now:
                return False
            if (
                claim.get("provider_submission_started") is True
                or claim.get("provider_submission_accepted") is True
                or claim.get("provider_submission_outcome_unknown") is True
            ):
                return False
            intent_ref = None
            intent_snapshot = None
            if claim.get("billing_enabled") is True:
                intent_ref = client.collection(self._reservations_collection).document(
                    str(claim.get("local_turn_id") or "")
                )
                intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
                intent = intent_snapshot.to_dict() or {}
                if (
                    intent_snapshot.exists
                    and (
                        intent.get("provider_submission_accepted") is True
                        or intent.get("provider_submission_outcome_unknown") is True
                    )
                ):
                    return False
            released_claim = {
                **claim,
                "state": "not_submitted",
                "released_at": now,
                "release_reason": "expired_before_submission_started",
                "lease_expires_at": None,
            }
            transaction.set(claim_ref, released_claim)
            if intent_ref is not None and intent_snapshot is not None and intent_snapshot.exists:
                transaction.update(
                    intent_ref,
                    {
                        "turn_intent_state": "not_submitted",
                        "not_submitted_at": now,
                        "not_submitted_reason": "expired_before_submission_started",
                        "session_turn_claim_state": "not_submitted",
                        "session_turn_claim_lease_expires_at": None,
                        "usage_reconciliation_status": "not_required",
                        "usage_reconciliation_next_attempt_at": None,
                        "updated_at": now,
                    },
                )
            return True

        return operation(transaction)

    def associate_provider_turn(
        self,
        client: Any,
        *,
        claim_id: str,
        session_id: str,
        turn_id: str,
        claim_token: str,
        provider_turn_id: str,
        owner_uid: str,
        request_id: str | None,
        terminal: bool,
        terminal_status: str | None = None,
        intent_completed: bool | None = None,
    ) -> bool:
        from google.cloud import firestore

        provider_turn_id = str(provider_turn_id).strip()
        if not provider_turn_id:
            raise ValueError("provider_turn_id is required")
        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(claim_id)
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        # Keep a global uniqueness record in this collection so an accidental
        # repeated provider ID cannot be attributed from two sessions.
        attribution_ref = client.collection(self._claims_collection).document(
            self.provider_attribution_document_id(provider_turn_id)
        )
        transaction = client.transaction()
        set_intent_completed = terminal if intent_completed is None else intent_completed

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            attribution_snapshot = get_transaction_document_snapshot(
                transaction, attribution_ref
            )
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            attribution = attribution_snapshot.to_dict() or {}
            if attribution_snapshot.exists and attribution.get("local_turn_id") != turn_id:
                raise SessionTurnClaimError(
                    "provider_turn_already_attributed",
                    "This OpenAI provider turn is already associated with another local request.",
                )
            self._require_claim_identity(
                claim,
                claim_id=claim_id,
                session_id=session_id,
                turn_id=turn_id,
                claim_token=claim_token,
                owner_uid=owner_uid,
            )
            existing_provider_turn_id = str(claim.get("provider_turn_id") or "").strip()
            if existing_provider_turn_id and existing_provider_turn_id != provider_turn_id:
                raise SessionTurnClaimError(
                    "local_turn_provider_turn_conflict",
                    "This local request is already associated with a different OpenAI provider turn.",
                )
            if not attribution_snapshot.exists:
                transaction.create(
                    attribution_ref,
                    {
                        "version": 1,
                        "provider_turn_id": provider_turn_id,
                        "local_turn_id": turn_id,
                        "session_id": session_id,
                        "claim_id": claim_id,
                        "owner_uid": owner_uid,
                        "request_id": request_id,
                        "associated_at": now,
                        "terminal": terminal,
                        "terminal_status": terminal_status,
                    },
                )
            elif terminal and attribution.get("terminal") is not True:
                transaction.update(
                    attribution_ref,
                    {
                        "terminal": True,
                        "terminal_status": terminal_status,
                        "terminal_at": now,
                    },
                )

            updated_claim = dict(claim)
            updated_claim.update(
                {
                    "provider_turn_id": provider_turn_id,
                    "provider_submission_accepted": True,
                    "provider_turn_terminal": terminal,
                    "provider_terminal_status": terminal_status,
                }
            )
            if terminal:
                updated_claim.update(
                    {
                        "state": "completed",
                        "completed_at": now,
                        "released_at": now,
                        "lease_expires_at": None,
                    }
                )
            else:
                duration = max(1, int(claim.get("lease_seconds") or 900))
                updated_claim["lease_expires_at"] = now + timedelta(seconds=duration)
                updated_claim["last_recovery_at"] = now
            transaction.set(claim_ref, updated_claim)

            if intent_snapshot.exists:
                intent_updates: dict[str, Any] = {
                    "provider_root_turn_id": provider_turn_id,
                    "provider_submission_accepted": True,
                    "session_turn_claim_state": "completed" if terminal else "active",
                    "session_turn_claim_lease_expires_at": updated_claim[
                        "lease_expires_at"
                    ],
                    "updated_at": now,
                }
                if terminal:
                    intent_updates.update(
                        {
                            "provider_terminal_confirmed": True,
                            "provider_terminal_at": now,
                            "provider_terminal_status": terminal_status,
                        }
                    )
                if set_intent_completed:
                    intent_updates["turn_intent_state"] = "completed"
                elif not terminal:
                    intent_updates.update(
                        {
                            "turn_intent_state": "submitted",
                            "usage_reconciliation_next_attempt_at": now,
                        }
                    )
                transaction.update(intent_ref, intent_updates)
            return True

        return operation(transaction)

    def defer_expired_claim(
        self,
        client: Any,
        *,
        claim_id: str,
        turn_id: str,
        claim_token: str,
        recovery_result: str,
    ) -> bool:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        claim_ref = client.collection(self._claims_collection).document(claim_id)
        intent_ref = client.collection(self._reservations_collection).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def operation(transaction):
            claim_snapshot = get_transaction_document_snapshot(transaction, claim_ref)
            intent_snapshot = get_transaction_document_snapshot(transaction, intent_ref)
            claim = claim_snapshot.to_dict() or {}
            if claim.get("state") != "active" or claim.get("local_turn_id") != turn_id:
                return False
            if claim.get("claim_token") != claim_token:
                return False
            duration = max(1, int(claim.get("lease_seconds") or 900))
            attempts = max(0, int(claim.get("recovery_attempt_count") or 0)) + 1
            expires_at = now + timedelta(seconds=duration)
            transaction.update(
                claim_ref,
                {
                    "lease_expires_at": expires_at,
                    "last_recovery_at": now,
                    "last_recovery_result": recovery_result[:160],
                    "recovery_attempt_count": attempts,
                    "updated_at": now,
                },
            )
            if intent_snapshot.exists:
                transaction.update(
                    intent_ref,
                    {
                        "session_turn_claim_state": "active",
                        "session_turn_claim_lease_expires_at": expires_at,
                        "session_turn_claim_recovery_attempt_count": attempts,
                        "last_intent_recovery_at": now,
                        "last_intent_recovery_result": recovery_result[:160],
                        "usage_reconciliation_next_attempt_at": expires_at,
                        "updated_at": now,
                    },
                )
            return True

        return operation(transaction)

    def expired_claims(
        self,
        client: Any,
        *,
        now: datetime,
        limit: int,
        shard_id: int | None = None,
    ):
        query = client.collection(self._claims_collection)
        if shard_id is not None:
            query = query.where("reconciliation_shard", "==", int(shard_id))
        return list(
            query.where("lease_expires_at", "<=", now)
            .order_by("lease_expires_at")
            .limit(max(1, int(limit)))
            .stream()
        )

    @staticmethod
    def _require_active_claim(claim: Any, turn_id: str, claim_token: str) -> None:
        if (
            not isinstance(claim, dict)
            or claim.get("state") != "active"
            or claim.get("local_turn_id") != turn_id
            or claim.get("claim_token") != claim_token
        ):
            raise SessionTurnClaimError(
                "session_turn_claim_lost",
                "The active session claim no longer belongs to this local request.",
            )

    @staticmethod
    def _require_claim_identity(
        claim: Any,
        *,
        claim_id: str,
        session_id: str,
        turn_id: str,
        claim_token: str,
        owner_uid: str,
    ) -> None:
        if (
            not isinstance(claim, dict)
            or claim.get("claim_id") != claim_id
            or claim.get("session_id") != session_id
            or claim.get("local_turn_id") != turn_id
            or claim.get("claim_token") != claim_token
            or claim.get("owner_uid") != owner_uid
            or claim.get("state") not in {"active", "completed"}
        ):
            raise SessionTurnClaimError(
                "session_turn_claim_lost",
                "The session claim no longer belongs to this local request.",
            )


def billing_reconciliation_shard(
    session_id: str | None,
    turn_id: str,
    shard_count: int,
) -> int:
    shard_key = str(session_id or "").strip() or str(turn_id)
    return int.from_bytes(hashlib.sha256(shard_key.encode("utf-8")).digest()[:8], "big") % max(1, shard_count)


def _turn_shard(turn_id: str, shard_count: int) -> int:
    return billing_reconciliation_shard(None, turn_id, shard_count)


def _as_utc_or_none(value: Any) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
