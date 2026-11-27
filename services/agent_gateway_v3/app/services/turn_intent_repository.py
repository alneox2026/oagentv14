"""Durable, zero-hold intent records for OpenAI-managed agent turns."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import logging
from typing import Any, Callable

from common.session_turn_claims import billing_reconciliation_shard
from services.agent_gateway_v3.app.core.config import get_settings
from services.agent_gateway_v3.app.core.errors import ApiError
from services.agent_gateway_v3.app.services.firestore_client import get_firestore_client

LOGGER = logging.getLogger(__name__)


class TurnIntentRepository:
    """Write a privacy-minimal intent before provider submission.

    These records do not reserve or debit wallet funds. The worker reuses the
    billing-reservation collection as its durable recovery queue.
    """

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client

    async def create(
        self,
        *,
        turn_id: str,
        idempotency_key: str,
        user_id: str,
        agent_id: str,
        model: str,
        pricing_version: str,
        pricing_snapshot: dict[str, Any],
        thread_id: str,
        session_id: str,
        message: str,
        request_id: str,
        minimum_balance_nanos: int,
    ) -> None:
        await asyncio.to_thread(
            self._create_sync,
            turn_id=turn_id,
            idempotency_key=idempotency_key,
            user_id=user_id,
            agent_id=agent_id,
            model=model,
            pricing_version=pricing_version,
            pricing_snapshot=pricing_snapshot,
            thread_id=thread_id,
            session_id=session_id,
            message=message,
            request_id=request_id,
            minimum_balance_nanos=minimum_balance_nanos,
        )

    def _create_sync(
        self,
        *,
        turn_id: str,
        idempotency_key: str,
        user_id: str,
        agent_id: str,
        model: str,
        pricing_version: str,
        pricing_snapshot: dict[str, Any],
        thread_id: str,
        session_id: str,
        message: str,
        request_id: str,
        minimum_balance_nanos: int,
    ) -> None:
        now = datetime.now(timezone.utc)
        client = self._firestore_client_factory()
        reference = client.collection(
            self._settings.billing_reservations_collection
        ).document(turn_id)
        recovery_start = max(
            1,
            int(self._settings.upstream_total_timeout_seconds) + 30,
        )
        retention_seconds = max(
            1,
            int(self._settings.billing_usage_reconciliation_retention_seconds),
        )
        data = {
            "schema_version": 1,
            "turn_intent_version": 1,
            "reservation_id": turn_id,
            "turn_id": turn_id,
            "reconciliation_shard": billing_reconciliation_shard(
                session_id,
                turn_id,
                int(self._settings.billing_reconciliation_shard_count),
            ),
            "idempotency_key": idempotency_key,
            "request_id": request_id,
            "agent_id": agent_id,
            "pricing_model": model,
            "pricing_version": pricing_version,
            "pricing_snapshot": pricing_snapshot,
            "session_id": session_id,
            "thread_id": thread_id,
            "owner_uid": user_id,
            "billing_subject_id": user_id,
            "input_sha256": hashlib.sha256(message.encode("utf-8")).hexdigest(),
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
            + timedelta(seconds=recovery_start),
            "usage_recovery_hold_registered": False,
        }
        try:
            reference.create(data)
            return
        except Exception as exc:
            # A duplicate deterministic turn ID is a retry only when all
            # server-owned identity and input fields still match.
            snapshot = reference.get()
            if not getattr(snapshot, "exists", False):
                raise
            existing = snapshot.to_dict() or {}
            expected = {
                "turn_id": turn_id,
                "idempotency_key": idempotency_key,
                "owner_uid": user_id,
                "billing_subject_id": user_id,
                "agent_id": agent_id,
                "session_id": session_id,
                "thread_id": thread_id,
                "input_sha256": data["input_sha256"],
                "pricing_model": model,
                "pricing_version": pricing_version,
                "pricing_snapshot": pricing_snapshot,
            }
            if any(existing.get(key) != value for key, value in expected.items()):
                raise ApiError(
                    409,
                    "turn_idempotency_conflict",
                    "This turn ID was already used for a different user, session, or message.",
                ) from exc
            if existing.get("turn_intent_state") == "not_submitted":
                # A retry of a definitively rejected, idempotent request starts
                # a fresh recovery window before it can reach OpenAI. Keep the
                # original intent identity but move the timestamp anchor so a
                # later accepted outcome can be found in the saved session.
                reference.update(
                    {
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
                        + timedelta(seconds=recovery_start),
                        "updated_at": now,
                    }
                )
            LOGGER.info(
                "Reusing durable turn intent for idempotent request %s.", turn_id
            )

    async def mark_submitted(self, *, turn_id: str) -> None:
        await asyncio.to_thread(self._update_state_sync, turn_id, "submitted", None)

    async def mark_outcome_unknown(
        self,
        *,
        turn_id: str,
        reason: str,
    ) -> None:
        await asyncio.to_thread(
            self._update_state_sync,
            turn_id,
            "outcome_unknown",
            reason[:160],
        )

    async def mark_not_submitted(self, *, turn_id: str, reason: str) -> None:
        await asyncio.to_thread(
            self._update_state_sync,
            turn_id,
            "not_submitted",
            reason[:160],
        )

    def _update_state_sync(
        self,
        turn_id: str,
        state: str,
        reason: str | None,
    ) -> None:
        from google.cloud import firestore

        now = datetime.now(timezone.utc)
        client = self._firestore_client_factory()
        reference = client.collection(
            self._settings.billing_reservations_collection
        ).document(turn_id)
        transaction = client.transaction()

        @firestore.transactional
        def update(transaction):
            snapshot = reference.get(transaction=transaction)
            if not snapshot.exists:
                raise RuntimeError(f"Turn intent {turn_id} disappeared before state update.")
            current = snapshot.to_dict() or {}
            current_state = str(current.get("turn_intent_state") or "created")
            if current_state in {"completed", "not_submitted"}:
                return
            updates: dict[str, Any] = {"updated_at": now}
            if state == "submitted":
                updates.update(
                    {
                        "turn_intent_state": "submitted",
                        "provider_submission_accepted": True,
                        "submitted_at": current.get("submitted_at") or now,
                        "usage_reconciliation_next_attempt_at": now
                        + timedelta(
                            seconds=max(
                                1,
                                int(self._settings.upstream_total_timeout_seconds) + 30,
                            )
                        ),
                    }
                )
            elif state == "outcome_unknown":
                updates.update(
                    {
                        "turn_intent_state": "outcome_unknown",
                        "outcome_unknown_at": now,
                        "outcome_unknown_reason": reason,
                        "usage_reconciliation_next_attempt_at": now
                        + timedelta(
                            seconds=max(
                                1,
                                int(
                                    self._settings.billing_usage_reconciliation_initial_backoff_seconds
                                ),
                            )
                        ),
                    }
                )
            else:
                if current.get("provider_submission_accepted") is True:
                    updates.update(
                        {
                            "turn_intent_state": "outcome_unknown",
                            "outcome_unknown_at": now,
                            "outcome_unknown_reason": reason,
                        }
                    )
                else:
                    updates.update(
                        {
                            "turn_intent_state": "not_submitted",
                            "not_submitted_at": now,
                            "not_submitted_reason": reason,
                            "usage_reconciliation_status": "not_required",
                            "usage_reconciliation_next_attempt_at": None,
                        }
                    )
            transaction.update(reference, updates)

        update(transaction)
