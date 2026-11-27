"""Billing-ledger writes and monotonic OpenAI usage recovery."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from common.schemas import TurnCompletedEvent
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.bigquery_usage import bigquery_mode_enabled


NANOS_PER_USD = Decimal("1000000000")


class BillingLedgerRepository:
    """Creates each turn ledger once and fills delayed provider usage when found."""

    def __init__(self, collection: str | None = None) -> None:
        settings = get_settings()
        self._collection = collection or settings.billing_ledger_collection

    def document(self, client: Any, turn_id: str):
        return client.collection(self._collection).document(turn_id)

    def add_create_to_batch(
        self,
        batch: Any,
        client: Any,
        event: TurnCompletedEvent,
        *,
        existing_thread: dict[str, Any] | None = None,
    ) -> None:
        """Create the initial ledger once; delayed usage is updated separately."""
        payload = self._payload(event, existing_thread=existing_thread)
        batch.create(self.document(client, event.turn_id), payload)
        settings = get_settings()
        if bigquery_mode_enabled(settings.openai_cost_aggregation_mode):
            fact = self._bigquery_fact(payload, revision=1)
            batch.create(
                client.collection(settings.bigquery_usage_outbox_collection).document(event.turn_id),
                {
                    "schema_version": 1,
                    "turn_id": event.turn_id,
                    "usage_day": fact["usage_day"],
                    "revision": 1,
                    "shard_id": self._export_shard(event.turn_id),
                    "status": "pending",
                    "attempt_count": 0,
                    "next_attempt_at": datetime.now(timezone.utc),
                    "created_at": datetime.now(timezone.utc),
                    "updated_at": datetime.now(timezone.utc),
                    "fact": fact,
                },
            )

    def update_recovered_usage(
        self,
        client: Any,
        turn_id: str,
        usage: dict[str, Any],
    ) -> None:
        """Update only metering fields after a delayed Agents API usage lookup."""
        cost_usd = self._estimated_cost_usd(usage)
        cost_usd_nanos = self._cost_usd_nanos(cost_usd)
        updates = {
            "cost_status": self._optional_string(usage.get("cost_status"))
            or ("estimated" if cost_usd_nanos is not None else "unavailable"),
            "estimated_cost_usd": cost_usd,
            "estimated_cost_usd_nanos": cost_usd_nanos,
            "pricing_model": self._optional_string(usage.get("pricing_model")),
            "pricing_version": self._optional_string(usage.get("pricing_version")),
            "pricing_snapshot": self._mapping(usage.get("pricing_snapshot")),
            "pricing_unit": self._optional_string(usage.get("pricing_unit")),
            "pricing": self._mapping(usage.get("pricing")),
            "billable_tokens": self._mapping(usage.get("billable_tokens")),
            "token_counts": self._mapping(usage.get("token_counts")),
            "usage": usage,
        }
        settings = get_settings()
        if not bigquery_mode_enabled(settings.openai_cost_aggregation_mode):
            self.document(client, turn_id).update(updates)
            return

        # Update the current usage revision and its durable BigQuery outbox row
        # atomically. A worker exporting an older snapshot will notice the
        # revision change and leave the outbox pending for the newer row.
        from google.cloud import firestore

        ledger_ref = self.document(client, turn_id)
        outbox_ref = client.collection(settings.bigquery_usage_outbox_collection).document(turn_id)
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def update_revision(tx):
            snapshot = ledger_ref.get(transaction=tx)
            if not snapshot.exists:
                raise ValueError(f"Cannot revise missing billing ledger turn {turn_id}.")
            current = snapshot.to_dict() or {}
            revision = max(1, int(current.get("usage_revision", 1))) + 1
            changed = {**updates, "usage_revision": revision, "updated_at": datetime.now(timezone.utc)}
            revised = {**current, **changed}
            fact = self._bigquery_fact(revised, revision=revision)
            tx.update(ledger_ref, changed)
            tx.set(
                outbox_ref,
                {
                    "schema_version": 1,
                    "turn_id": turn_id,
                    "usage_day": fact["usage_day"],
                    "revision": revision,
                    "shard_id": self._export_shard(turn_id),
                    "status": "pending",
                    "attempt_count": 0,
                    "next_attempt_at": datetime.now(timezone.utc),
                    "updated_at": datetime.now(timezone.utc),
                    "fact": fact,
                },
            )

        update_revision(transaction)

    def _payload(
        self,
        event: TurnCompletedEvent,
        *,
        existing_thread: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        usage = event.usage if isinstance(event.usage, dict) else {}
        metadata = event.metadata if isinstance(event.metadata, dict) else {}
        billing = metadata.get("billing")
        billing_metadata = billing if isinstance(billing, dict) else {}
        cost_usd = self._estimated_cost_usd(usage)
        cost_usd_nanos = self._cost_usd_nanos(cost_usd)

        payload = {
            "schema_version": 1,
            "usage_revision": 1,
            "event_id": event.event_id,
            "turn_id": event.turn_id,
            "uid": event.user_id,
            "billing_subject_id": self._optional_string(
                billing_metadata.get("billing_subject_id")
            )
            or event.user_id,
            "billing_reservation_id": self._optional_string(
                billing_metadata.get("reservation_id")
                or billing_metadata.get("billing_reservation_id")
            ),
            "billing_reservation_nanos": self._nonnegative_int(
                billing_metadata.get("reserved_amount_nanos")
            ),
            "agent_id": event.agent_id,
            "thread_id": event.thread_id,
            "session_id": event.session_id,
            "created_at": event.created_at,
            "currency": "USD",
            "cost_status": self._optional_string(usage.get("cost_status"))
            or ("estimated" if cost_usd_nanos is not None else "unavailable"),
            "estimated_cost_usd": cost_usd,
            "estimated_cost_usd_nanos": cost_usd_nanos,
            "pricing_model": self._optional_string(usage.get("pricing_model")),
            "pricing_version": self._optional_string(usage.get("pricing_version")),
            "pricing_snapshot": self._mapping(usage.get("pricing_snapshot")),
            "pricing_unit": self._optional_string(usage.get("pricing_unit")),
            "pricing": self._mapping(usage.get("pricing")),
            "billable_tokens": self._mapping(usage.get("billable_tokens")),
            "token_counts": self._mapping(usage.get("token_counts")),
            "infrastructure_metering": (
                event.infrastructure_metering.model_dump(mode="json")
                if event.infrastructure_metering is not None
                else None
            ),
            "usage": usage,
        }
        # Preserve the server-owned environment snapshot on each immutable
        # turn record. Thread summaries are mutable (last_message_at advances),
        # so they cannot reliably reconstruct which sessions were active on a
        # past provider-cost day after a later turn updates the thread.
        if (
            isinstance(existing_thread, dict)
            and str(existing_thread.get("session_id") or "").strip()
            == event.session_id
        ):
            for field in (
                "openai_environment_type",
                "openai_container_size",
                "openai_session_created_at",
                "openai_session_attribution_version",
            ):
                if field in existing_thread:
                    payload[field] = existing_thread[field]
        return payload

    def _bigquery_fact(self, ledger: dict[str, Any], *, revision: int) -> dict[str, Any]:
        from services.agent_persistence_worker_v3.app.services.bigquery_usage import usage_fact_from_ledger

        settings = get_settings()
        return usage_fact_from_ledger(
            ledger,
            project_id=settings.openai_project_id,
            revision=revision,
            recorded_at=datetime.now(timezone.utc),
        )

    def _export_shard(self, turn_id: str) -> int:
        settings = get_settings()
        shard_count = max(1, settings.billing_reconciliation_shard_count)
        digest = hashlib.sha256(str(turn_id).encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % shard_count

    @staticmethod
    def _mapping(value: Any) -> dict[str, Any]:
        return dict(value) if isinstance(value, dict) else {}

    @staticmethod
    def _optional_string(value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned or None

    @staticmethod
    def _nonnegative_int(value: Any) -> int | None:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return value

    @staticmethod
    def _estimated_cost_usd(usage: dict[str, Any]) -> float | None:
        value = usage.get("estimated_cost_usd")
        if isinstance(value, bool) or value is None:
            return None
        try:
            cost = Decimal(str(value))
        except (InvalidOperation, ValueError):
            return None
        if not cost.is_finite() or cost < 0:
            return None
        return float(cost)

    @staticmethod
    def _cost_usd_nanos(cost_usd: float | None) -> int | None:
        if cost_usd is None:
            return None
        try:
            nanos = (Decimal(str(cost_usd)) * NANOS_PER_USD).to_integral_value(
                rounding=ROUND_HALF_UP
            )
        except (InvalidOperation, ValueError):
            return None
        return int(nanos)
