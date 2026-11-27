"""Worker-owned, zero-hold lifecycle markers for completed turns."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any

from common.schemas import TurnCompletedEvent
from common.session_turn_claims import billing_reconciliation_shard
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError


class BillingReservationRepository:
    """Creates the turn lifecycle marker atomically with its immutable ledger.

    The legacy collection name is retained for schema compatibility, but new
    documents are not wallet holds: the gateway performs a read-only minimum
    balance check, and estimates are not subtracted from wallet balance.
    """

    def __init__(self, collection: str | None = None) -> None:
        self._collection = collection or get_settings().billing_reservations_collection
        self._settings = get_settings()

    def add_create_to_batch(
        self, batch: Any, client: Any, event: TurnCompletedEvent
    ) -> None:
        metadata = event.metadata if isinstance(event.metadata, dict) else {}
        billing = metadata.get("billing")
        if not isinstance(billing, dict):
            return
        turn_id = str(event.turn_id)
        reservation_id = str(
            billing.get("reservation_id") or billing.get("billing_reservation_id") or ""
        ).strip()
        subject_id = str(billing.get("billing_subject_id") or "").strip()
        if reservation_id != turn_id or subject_id != event.user_id:
            raise RetryableWorkerError(
                f"Billing metadata does not match completed turn {turn_id}."
            )

        now = datetime.now(timezone.utc)
        usage = event.usage if isinstance(event.usage, dict) else {}
        provider_pending = _has_pending_provider_usage(usage)
        reports = usage.get("raw_turn_usage_reports")
        provider_terminal_confirmed = usage.get("provider_terminal_confirmed") is True or (
            isinstance(reports, list)
            and bool(reports)
            and _nonnegative_int(usage.get("completed_agent_turn_count")) > 0
        )
        provisional_estimate = (
            provider_pending
            and self._settings.billing_batch_settlement_enabled
            and usage.get("estimated_cost_usd") is not None
        )
        status = (
            "late_usage_pending"
            if provider_pending and not provisional_estimate
            else "completed_pending"
        )
        data: dict[str, Any] = {
            "schema_version": 1,
            "reservation_id": turn_id,
            "turn_id": turn_id,
            "reconciliation_shard": billing_reconciliation_shard(
                event.session_id,
                turn_id,
                int(self._settings.billing_reconciliation_shard_count),
            ),
            "request_id": billing.get("request_id"),
            "agent_id": event.agent_id,
            "session_id": event.session_id,
            "thread_id": event.thread_id,
            "owner_uid": event.user_id,
            "billing_subject_id": subject_id,
            # Compact, per-turn allocation basis lets daily cost aggregation
            # pair assessed reservation amounts with their model components
            # without retaining a second in-memory copy of every ledger turn.
            "billing_model": str(usage.get("pricing_model") or "").strip() or None,
            "billing_estimated_cost_breakdown_usd": (
                dict(usage.get("estimated_cost_breakdown_usd"))
                if isinstance(usage.get("estimated_cost_breakdown_usd"), dict)
                else None
            ),
            "currency": "USD",
            "reserved_amount_nanos": 0,
            "minimum_balance_nanos": _nonnegative_int(
                billing.get("minimum_balance_nanos")
            ),
            "authorization_mode": "minimum_balance_check",
            "status": status,
            "turn_intent_state": (
                "completed" if provider_terminal_confirmed else "outcome_unknown"
            ),
            "provider_submission_accepted": provider_terminal_confirmed,
            "billing_settlement_next_attempt_at": now
            if status == "completed_pending"
            else None,
            "created_at": event.created_at or now,
            "turn_created_at": event.created_at or now,
            "updated_at": now,
        }
        if isinstance(reports, list) and reports:
            root_turn_ids = [
                str(report.get("turn_id") or "").strip()
                for report in reports
                if isinstance(report, dict)
                and not str(report.get("subagent_id") or "").strip()
                and str(report.get("turn_id") or "").strip()
                and not str(report.get("turn_id") or "").startswith("root:")
            ]
            if len(root_turn_ids) == 1:
                data["provider_root_turn_id"] = root_turn_ids[0]
        if provider_terminal_confirmed:
            data["provider_terminal_at"] = now
            data["provider_terminal_status"] = usage.get("provider_terminal_status")
        if provider_pending:
            data.update(
                {
                    "usage_reconciliation_status": "pending",
                    "usage_reconciliation_attempt_count": 0,
                    "usage_reconciliation_started_at": now,
                    "usage_reconciliation_deadline_at": now
                    + timedelta(
                        seconds=max(
                            1,
                            self._settings.billing_usage_reconciliation_retention_seconds,
                        )
                    ),
                    "usage_reconciliation_next_attempt_at": now
                    + timedelta(
                        seconds=max(
                            1,
                            self._settings.billing_usage_reconciliation_initial_backoff_seconds,
                        )
                    ),
                    "usage_recovery_hold_registered": False,
                }
            )
        else:
            data.update(
                {
                    "usage_reconciliation_status": "complete",
                    "usage_reconciliation_completed_at": now,
                    "usage_reconciliation_next_attempt_at": None,
                    "usage_recovery_hold_registered": False,
                }
            )

        reference = client.collection(self._collection).document(turn_id)
        existing_snapshot = reference.get()
        if existing_snapshot.exists:
            existing = existing_snapshot.to_dict() or {}
            if existing.get("turn_intent_version") == 1:
                expected_hash = hashlib.sha256(
                    event.user_message.encode("utf-8")
                ).hexdigest()
                identity_fields = {
                    "turn_id": turn_id,
                    "idempotency_key": turn_id,
                    "owner_uid": event.user_id,
                    "billing_subject_id": subject_id,
                    "agent_id": event.agent_id,
                    "thread_id": event.thread_id,
                    "session_id": event.session_id,
                    "input_sha256": expected_hash,
                }
                if any(
                    existing.get(field) != expected
                    for field, expected in identity_fields.items()
                ):
                    raise RetryableWorkerError(
                        f"Turn intent identity does not match completed event {turn_id}."
                    )
                # Preserve the original intent timestamp and idempotency data.
                for field in (
                    "created_at",
                    "turn_created_at",
                    "idempotency_key",
                    "input_sha256",
                    "submitted_at",
                    "outcome_unknown_at",
                    "outcome_unknown_reason",
                    "provider_root_turn_id",
                ):
                    if field in existing and field in data:
                        data.pop(field)
                data["provider_submission_accepted"] = (
                    existing.get("provider_submission_accepted") is True
                    or provider_terminal_confirmed
                )
                data["turn_intent_state"] = (
                    "completed" if provider_terminal_confirmed else "outcome_unknown"
                )
                batch.set(reference, data, merge=True)
            else:
                batch.set(reference, data, merge=True)
        else:
            batch.create(reference, data)


def _has_pending_provider_usage(usage: dict[str, Any]) -> bool:
    if usage.get("provider") != "openai_agents_api":
        return False
    reports = usage.get("raw_turn_usage_reports")
    if usage.get("provider_terminal_confirmed") is not True and not (
        isinstance(reports, list)
        and reports
        and _nonnegative_int(usage.get("completed_agent_turn_count")) > 0
    ):
        return True
    if not isinstance(reports, list) or not reports:
        return True
    missing = usage.get("missing_usage_turn_count", 0)
    if isinstance(missing, int) and not isinstance(missing, bool) and missing > 0:
        return True
    if usage.get("usage_reporting_complete") is False:
        return True
    return isinstance(reports, list) and any(
        isinstance(report, dict)
        and not _has_complete_usage(report.get("usage"))
        for report in reports
    )


def _has_complete_usage(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    input_tokens = value.get("input_tokens")
    output_tokens = value.get("output_tokens")
    total_tokens = value.get("total_tokens")
    return all(
        isinstance(item, int) and not isinstance(item, bool) and item >= 0
        for item in (input_tokens, output_tokens, total_tokens)
    )


def _nonnegative_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value
