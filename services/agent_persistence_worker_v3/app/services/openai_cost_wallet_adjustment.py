"""Idempotent wallet true-ups for customer shares of OpenAI daily costs."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from common.billing import customer_billing_period_document_id, customer_wallet_document_id, nonnegative_int
from common.firestore import get_transaction_document_snapshot
from common.openai_cost_allocation import POLICY_VERSION
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client


@dataclass(frozen=True)
class OpenAICostWalletAdjustmentResult:
    status: str
    target_cost_nanos: int
    provisional_cost_nanos: int
    delta_nanos: int
    charged_nanos: int = 0
    debt_added_nanos: int = 0
    debt_reduced_nanos: int = 0
    refunded_nanos: int = 0
    failed_components: tuple[str, ...] = ()


class OpenAICostWalletAdjustmentService:
    """Applies actual-minus-provisional daily cost through the shared wallet."""

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
        transaction_runner: Callable[[Any, Callable[[Any], Any]], Any] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._transaction_runner = transaction_runner or _run_firestore_transaction

    def prepare_component_settlements(
        self,
        *,
        billing_subject_id: str,
        owner_uid: str,
        project_id: str,
        day_start: datetime,
        component_settlements: dict[str, dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        """Externalize large container evidence before queue documents are written."""
        day = _as_utc(day_start)
        scope = f"{project_id}:{day:%Y-%m-%d}:{billing_subject_id}"
        state_id = hashlib.sha256(scope.encode("utf-8")).hexdigest()
        client = self._firestore_client_factory()
        state_ref = client.collection(self._settings.openai_cost_allocations_collection).document(state_id)
        prepared: dict[str, dict[str, Any]] = {}
        for component, raw_settlement in component_settlements.items():
            if not isinstance(raw_settlement, dict):
                raise RetryableWorkerError("OpenAI cost component settlement is malformed.")
            settlement = dict(raw_settlement)
            evidence_rows = settlement.get("allocation_evidence", [])
            if not isinstance(evidence_rows, list):
                raise RetryableWorkerError("OpenAI cost component evidence must be a list.")
            settlement["allocation_evidence"] = _externalize_container_session_evidence(
                client=client,
                state_ref=state_ref,
                project_id=project_id,
                billing_subject_id=billing_subject_id,
                owner_uid=owner_uid,
                day=day,
                component=component,
                evidence_rows=evidence_rows,
            )
            prepared[component] = settlement
        return prepared

    def apply_sync(
        self,
        *,
        billing_subject_id: str,
        owner_uid: str,
        project_id: str,
        day_start: datetime,
        provider_actual_cost_nanos: int,
        provisional_assessed_cost_nanos: int,
        allocation_evidence: list[dict[str, Any]] | None = None,
        component_settlements: dict[str, dict[str, Any]] | None = None,
        work_manifest_id: str | None = None,
        work_generation: str | None = None,
    ) -> OpenAICostWalletAdjustmentResult:
        if not billing_subject_id.strip() or not owner_uid.strip():
            raise RetryableWorkerError("OpenAI cost allocation requires a customer and wallet owner.")
        target = _nonnegative(provider_actual_cost_nanos, "provider_actual_cost_nanos")
        provisional = _nonnegative(provisional_assessed_cost_nanos, "provisional_assessed_cost_nanos")
        evidence = allocation_evidence or []
        incoming_components: dict[str, dict[str, Any]] | None = None
        if component_settlements is not None:
            incoming_components = {}
            for component, settlement in component_settlements.items():
                component_key = str(component).strip()
                if not component_key or len(component_key) > 180 or not isinstance(settlement, dict):
                    raise RetryableWorkerError("OpenAI cost allocation contains an invalid component settlement.")
                component_evidence = settlement.get("allocation_evidence", [])
                if not isinstance(component_evidence, list):
                    raise RetryableWorkerError("OpenAI cost component evidence must be a list.")
                incoming_components[component_key] = {
                    "provider_actual_cost_nanos": _nonnegative(
                        settlement.get("provider_actual_cost_nanos", 0),
                        "component_provider_actual_cost_nanos",
                    ),
                    "provisional_assessed_cost_nanos": _nonnegative(
                        settlement.get("provisional_assessed_cost_nanos", 0),
                        "component_provisional_assessed_cost_nanos",
                    ),
                    "allocation_evidence": component_evidence,
                }
        day = _as_utc(day_start)
        month_key, month_start, month_end = _billing_period(day)
        scope = f"{project_id}:{day:%Y-%m-%d}:{billing_subject_id}"
        state_id = hashlib.sha256(scope.encode("utf-8")).hexdigest()
        client = self._firestore_client_factory()
        state_ref = client.collection(self._settings.openai_cost_allocations_collection).document(state_id)
        wallet_id = customer_wallet_document_id(billing_subject_id)
        period_id = customer_billing_period_document_id(billing_subject_id, month_key)
        wallet_ref = client.collection(self._settings.wallets_collection).document(wallet_id)
        period_ref = client.collection(self._settings.customer_billing_periods_collection).document(period_id)
        now = datetime.now(timezone.utc)
        if bool(work_manifest_id) != bool(work_generation):
            raise RetryableWorkerError(
                "Allocation work must provide both its manifest ID and generation."
            )
        manifest_ref = (
            client.collection(self._settings.openai_cost_adjustment_work_collection)
            .document(f"day_{work_manifest_id}")
            if work_manifest_id
            else None
        )
        failed_components: list[str] = []
        if incoming_components is not None:
            prepared_components: dict[str, dict[str, Any]] = {}
            for component, settlement in incoming_components.items():
                try:
                    settlement["allocation_evidence"] = _externalize_container_session_evidence(
                        client=client,
                        state_ref=state_ref,
                        project_id=project_id,
                        billing_subject_id=billing_subject_id,
                        owner_uid=owner_uid,
                        day=day,
                        component=component,
                        evidence_rows=settlement["allocation_evidence"],
                    )
                except RetryableWorkerError:
                    failed_components.append(component)
                    continue
                prepared_components[component] = settlement
            incoming_components = prepared_components
            if not incoming_components:
                return OpenAICostWalletAdjustmentResult(
                    "evidence_pending", 0, 0, 0,
                    failed_components=tuple(sorted(failed_components)),
                )
        else:
            evidence = _externalize_container_session_evidence(
                client=client,
                state_ref=state_ref,
                project_id=project_id,
                billing_subject_id=billing_subject_id,
                owner_uid=owner_uid,
                day=day,
                component=None,
                evidence_rows=evidence,
            )

        def operation(transaction: Any) -> OpenAICostWalletAdjustmentResult:
            effective_target = target
            effective_provisional = provisional
            effective_evidence = evidence
            state_snapshot = get_transaction_document_snapshot(transaction, state_ref)
            wallet_snapshot = get_transaction_document_snapshot(transaction, wallet_ref)
            period_snapshot = get_transaction_document_snapshot(transaction, period_ref)
            manifest_snapshot = (
                get_transaction_document_snapshot(transaction, manifest_ref)
                if manifest_ref is not None
                else None
            )
            if manifest_snapshot is not None:
                manifest = manifest_snapshot.to_dict() or {}
                if (
                    not manifest_snapshot.exists
                    or manifest.get("status") != "ready"
                    or manifest.get("generation") != work_generation
                ):
                    raise RetryableWorkerError(
                        "OpenAI customer adjustment work was superseded before wallet application."
                    )
            if not wallet_snapshot.exists:
                raise RetryableWorkerError("Wallet is missing for OpenAI provider cost allocation.")
            state = state_snapshot.to_dict() or {}
            wallet = wallet_snapshot.to_dict() or {}
            period = period_snapshot.to_dict() or {}
            if (
                wallet.get("status") != "active"
                or wallet.get("owner_uid") != owner_uid
                or wallet.get("billing_subject_id") != billing_subject_id
            ):
                raise RetryableWorkerError("Wallet ownership or status does not match OpenAI cost allocation.")
            previous_adjustment = _signed_int(
                state.get("applied_adjustment_nanos", 0), "applied_adjustment_nanos"
            )
            legacy_adjustment_offset = _signed_int(
                state.get("legacy_adjustment_offset_nanos", 0),
                "legacy_adjustment_offset_nanos",
            )
            verified_components: dict[str, dict[str, Any]] | None = None
            if incoming_components is not None:
                stored_components = state.get("verified_components")
                has_component_history = isinstance(stored_components, dict)
                verified_components = (
                    {str(key): dict(value) for key, value in stored_components.items() if isinstance(value, dict)}
                    if isinstance(stored_components, dict)
                    else {}
                )
                verified_components.update(incoming_components)
                effective_target = sum(
                    _nonnegative(value.get("provider_actual_cost_nanos", 0), "component_provider_actual_cost_nanos")
                    for value in verified_components.values()
                )
                effective_provisional = sum(
                    _nonnegative(value.get("provisional_assessed_cost_nanos", 0), "component_provisional_assessed_cost_nanos")
                    for value in verified_components.values()
                )
                effective_evidence = [
                    {"allocation_component": component, **row}
                    for component, value in sorted(verified_components.items())
                    for row in value.get("allocation_evidence", [])
                    if isinstance(row, dict)
                ]
                if state_snapshot.exists and not has_component_history:
                    # Preserve the already-applied flat true-up as the baseline
                    # while this customer/day moves to category-level state.
                    # Future verified category revisions then adjust only by
                    # the change from this migration baseline.
                    legacy_adjustment_offset = previous_adjustment - (
                        effective_target - effective_provisional
                    )
            required_adjustment = (
                effective_target - effective_provisional + legacy_adjustment_offset
            )
            delta = required_adjustment - previous_adjustment
            if (
                delta == 0
                and state.get("provider_actual_cost_nanos") == effective_target
                and state.get("provisional_assessed_cost_nanos") == effective_provisional
                and state.get("policy_version") == POLICY_VERSION
                and state.get("allocation_evidence", []) == effective_evidence
                and (
                    incoming_components is None
                    or (
                        state.get("verified_components", {}) == verified_components
                        and state.get("legacy_adjustment_offset_nanos", 0)
                        == legacy_adjustment_offset
                    )
                )
            ):
                return OpenAICostWalletAdjustmentResult(
                    "unchanged", effective_target, effective_provisional, 0
                )

            try:
                available = nonnegative_int(wallet.get("available_credit_nanos", 0), field_name="available_credit_nanos")
                settled_usage = nonnegative_int(wallet.get("settled_usage_nanos", 0), field_name="settled_usage_nanos")
                usage_debt = nonnegative_int(wallet.get("usage_debt_nanos", 0), field_name="usage_debt_nanos")
                lifetime_debt = nonnegative_int(wallet.get("lifetime_usage_debt_added_nanos", 0), field_name="lifetime_usage_debt_added_nanos")
                previous_period_estimated = nonnegative_int(period.get("usage_estimated_nanos", 0), field_name="usage_estimated_nanos")
                previous_period_collected = nonnegative_int(period.get("collected_usage_nanos", 0), field_name="collected_usage_nanos")
                previous_period_debt = nonnegative_int(period.get("uncollected_usage_nanos", 0), field_name="uncollected_usage_nanos")
            except ValueError as exc:
                raise RetryableWorkerError("Wallet or billing period has invalid values during OpenAI cost allocation.") from exc

            charged = debt_added = debt_reduced = refunded = 0
            new_available = available
            new_settled_usage = settled_usage
            new_usage_debt = usage_debt
            new_lifetime_debt = lifetime_debt
            if delta > 0:
                charged = min(delta, available)
                debt_added = delta - charged
                new_available -= charged
                new_settled_usage += charged
                new_usage_debt += debt_added
                new_lifetime_debt += debt_added
            elif delta < 0:
                reduction = -delta
                debt_reduced = min(reduction, usage_debt)
                refunded = reduction - debt_reduced
                new_available += refunded
                new_settled_usage = max(0, settled_usage - refunded)
                new_usage_debt -= debt_reduced

            revision = _nonnegative(state.get("revision", 0), "revision") + int(delta != 0)
            adjustment_id = f"openai_cost_{state_id[:32]}_{revision:06d}"
            transaction_ref = client.collection(self._settings.wallet_transactions_collection).document(adjustment_id)
            # Read idempotency marker before issuing any writes, as required by Firestore.
            if delta:
                transaction_snapshot = get_transaction_document_snapshot(transaction, transaction_ref)
                if transaction_snapshot.exists:
                    return OpenAICostWalletAdjustmentResult(
                        "already_applied", effective_target, effective_provisional, 0
                    )

            if delta:
                transaction.create(
                    transaction_ref,
                    {
                        "schema_version": 1,
                        "transaction_id": adjustment_id,
                        "transaction_type": "openai_provider_cost_adjustment",
                        "status": "adjusted",
                        "billing_subject_id": billing_subject_id,
                        "owner_uid": owner_uid,
                        "wallet_document_id": wallet_id,
                        "currency": "USD",
                        "provider": "openai",
                        "project_id": project_id,
                        "policy_version": POLICY_VERSION,
                    "allocation_evidence": effective_evidence,
                        **({"verified_components": verified_components} if verified_components is not None else {}),
                        "cost_day": day,
                        "prior_adjustment_nanos": previous_adjustment,
                        "provider_actual_cost_nanos": effective_target,
                        "provisional_assessed_cost_nanos": effective_provisional,
                        "legacy_adjustment_offset_nanos": legacy_adjustment_offset,
                        "adjustment_delta_nanos": delta,
                        "amount_nanos": charged,
                        "shortfall_nanos": debt_added,
                        "debt_reduced_nanos": debt_reduced,
                        "refunded_nanos": refunded,
                        "remaining_usage_debt_nanos": new_usage_debt,
                        "period_id": period_id,
                        "created_at": now,
                    },
                )
                transaction.update(
                    wallet_ref,
                    {
                        "available_credit_nanos": new_available,
                        "settled_usage_nanos": new_settled_usage,
                        "usage_debt_nanos": new_usage_debt,
                        "lifetime_usage_debt_added_nanos": new_lifetime_debt,
                        "updated_at": now,
                        "last_settlement_at": now,
                        "last_openai_cost_adjustment_at": now,
                    },
                )
                period_updates = {
                    "usage_estimated_nanos": max(0, previous_period_estimated + delta),
                    "collected_usage_nanos": max(0, previous_period_collected + charged - refunded),
                    "uncollected_usage_nanos": max(0, previous_period_debt + debt_added - debt_reduced),
                    "openai_provider_cost_adjustment_nanos": int(period.get("openai_provider_cost_adjustment_nanos", 0)) + delta,
                    "last_provider_cost_reconciliation_at": now,
                    "updated_at": now,
                }
                if period_snapshot.exists:
                    transaction.update(period_ref, period_updates)
                else:
                    transaction.create(
                        period_ref,
                        {
                            "schema_version": 1,
                            "billing_subject_id": billing_subject_id,
                            "owner_uid": owner_uid,
                            "currency": "USD",
                            "period_key": month_key,
                            "period_start": month_start,
                            "period_end": month_end,
                            "status": "open",
                            "created_at": now,
                            **period_updates,
                        },
                    )

            state_payload = {
                "schema_version": 1,
                "allocation_state_id": state_id,
                "billing_subject_id": billing_subject_id,
                "owner_uid": owner_uid,
                "provider": "openai",
                "project_id": project_id,
                "cost_day": day,
                "policy_version": POLICY_VERSION,
                "allocation_evidence": effective_evidence,
                **({"verified_components": verified_components} if verified_components is not None else {}),
                "provider_actual_cost_nanos": effective_target,
                "provisional_assessed_cost_nanos": effective_provisional,
                "legacy_adjustment_offset_nanos": legacy_adjustment_offset,
                "applied_adjustment_nanos": required_adjustment,
                "revision": revision,
                "updated_at": now,
            }
            if state_snapshot.exists:
                transaction.update(state_ref, state_payload)
            else:
                transaction.create(state_ref, {**state_payload, "created_at": now})
            return OpenAICostWalletAdjustmentResult(
                "adjusted" if delta else "recorded",
                effective_target,
                effective_provisional,
                delta,
                charged,
                debt_added,
                debt_reduced,
                refunded,
            )

        result = self._transaction_runner(client, operation)
        if not failed_components:
            return result
        return OpenAICostWalletAdjustmentResult(
            result.status,
            result.target_cost_nanos,
            result.provisional_cost_nanos,
            result.delta_nanos,
            result.charged_nanos,
            result.debt_added_nanos,
            result.debt_reduced_nanos,
            result.refunded_nanos,
            tuple(sorted(failed_components)),
        )


def _externalize_container_session_evidence(
    *,
    client: Any,
    state_ref: Any,
    project_id: str,
    billing_subject_id: str,
    owner_uid: str,
    day: datetime,
    component: str | None,
    evidence_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Persist per-session proof separately so daily state docs stay bounded.

    The parent customer/day allocation state keeps a compact, content-addressed
    manifest. Child records are deterministic and immutable for a given
    evidence revision, making retries idempotent while preserving revisions.
    """
    output: list[dict[str, Any]] = []
    pending_writes: list[tuple[Any, dict[str, Any]]] = []
    for raw_evidence in evidence_rows:
        if not isinstance(raw_evidence, dict):
            raise RetryableWorkerError("OpenAI allocation evidence contains a malformed row.")
        evidence = dict(raw_evidence)
        if evidence.get("weight_kind") != "hosted_container_sessions":
            output.append(evidence)
            continue

        persisted_session_evidence = evidence.get("session_evidence")
        if isinstance(persisted_session_evidence, dict):
            if (
                persisted_session_evidence.get("storage")
                != "openai_cost_allocations_child_collection"
                or persisted_session_evidence.get("parent_document_id") != state_ref.id
                or not persisted_session_evidence.get("evidence_set_id")
            ):
                raise RetryableWorkerError("Container allocation evidence points to an invalid parent record.")
            output.append(evidence)
            continue

        duration_weighted = (
            evidence.get("weight_unit") == "milliseconds"
            or "session_duration_weight_evidence" in evidence
        )
        sessions = (
            evidence.pop("session_duration_weight_evidence", None)
            if duration_weighted
            else evidence.pop("session_weight_evidence", None)
        )
        if not isinstance(sessions, list) or not sessions:
            raise RetryableWorkerError(
                "Container allocation is missing its per-session evidence records."
            )
        customer_weight = _nonnegative(evidence.get("customer_weight", 0), "customer_weight")
        customer_weight_total = _nonnegative(
            evidence.get("customer_weight_total", 0), "customer_weight_total"
        )
        if not duration_weighted and len(sessions) != customer_weight:
            raise RetryableWorkerError(
                "Container allocation session evidence count does not match its customer weight."
            )
        if duration_weighted and sum(
            _nonnegative(record.get("duration_weight_ms", 0), "duration_weight_ms")
            for record in sessions
            if isinstance(record, dict)
        ) != customer_weight:
            raise RetryableWorkerError(
                "Container allocation duration evidence does not match its customer weight."
            )
        container_size = str(evidence.get("container_size") or "").strip().lower()
        active_day = day.date().isoformat()
        normalized_sessions: list[dict[str, Any]] = []
        seen_session_ids: set[str] = set()
        for record in sessions:
            if not isinstance(record, dict):
                raise RetryableWorkerError("Container allocation has a malformed session record.")
            session_id = str(record.get("session_id") or "").strip()
            session_owner = str(record.get("owner_uid") or "").strip()
            created_at = record.get("session_created_at")
            record_day = str(record.get("active_day") or "").strip()
            record_size = str(record.get("container_size") or "").strip().lower()
            activity_basis = record.get("activity_basis")
            allowed_activity_bases = {
                "session_created_in_cost_day",
                "turn_in_cost_day",
                "thread_last_message_in_cost_day",
            }
            if (
                not session_id
                or session_id in seen_session_ids
                or record.get("billing_subject_id") != billing_subject_id
                or session_owner != owner_uid
                or record.get("environment_type") != "openai_hosted"
                or record_size != container_size
                or record_day != active_day
                or not isinstance(created_at, datetime)
                or (
                    not duration_weighted
                    and (
                        record.get("session_weight") != 1
                        or record.get("session_weight_total") != customer_weight_total
                    )
                )
                or (
                    duration_weighted
                    and (
                        record.get("duration_weight_complete") is not True
                        or record.get("duration_weight_source")
                        != "openai_turn_started_at_completed_at"
                        or record.get("duration_weight_resolution_ms") != 1000
                        or _nonnegative(
                            record.get("duration_weight_ms", 0), "duration_weight_ms"
                        ) <= 0
                        or _nonnegative(
                            record.get("ledger_turn_count", 0), "ledger_turn_count"
                        ) <= 0
                        or _nonnegative(
                            record.get("reported_root_turn_count", 0),
                            "reported_root_turn_count",
                        )
                        != _nonnegative(
                            record.get("ledger_turn_count", 0), "ledger_turn_count"
                        )
                        or _nonnegative(
                            record.get("missing_turn_count", 0), "missing_turn_count"
                        ) != 0
                        or record.get("duration_weight_total_ms")
                        != customer_weight_total
                    )
                )
                or not isinstance(activity_basis, list)
                or not activity_basis
                or any(not isinstance(value, str) for value in activity_basis)
                or not set(activity_basis).issubset(allowed_activity_bases)
            ):
                raise RetryableWorkerError(
                    "Container allocation session evidence does not match the billed customer, day, or size."
                )
            seen_session_ids.add(session_id)
            normalized_record = {
                    "session_id": session_id,
                    "billing_subject_id": billing_subject_id,
                    "owner_uid": session_owner,
                    "environment_type": "openai_hosted",
                    "container_size": record_size,
                    "session_created_at": _as_utc(created_at),
                    "active_day": active_day,
                    "activity_basis": sorted(set(activity_basis)),
                    "provider_row_index": _nonnegative(
                        record.get("provider_row_index", 0), "provider_row_index"
                    ),
                    "provider_line_item": str(record.get("provider_line_item") or ""),
                    "provider_amount_nanos": _nonnegative(
                        record.get("provider_amount_nanos", 0), "provider_amount_nanos"
                    ),
                    "provider_quantity": record.get("provider_quantity"),
                    "provider_quantity_unit": record.get("provider_quantity_unit"),
                    "session_allocated_cost_nanos": _nonnegative(
                        record.get("session_allocated_cost_nanos", 0),
                        "session_allocated_cost_nanos",
                    ),
                }
            if duration_weighted:
                normalized_record.update(
                    {
                        "duration_weight_ms": _nonnegative(
                            record.get("duration_weight_ms", 0), "duration_weight_ms"
                        ),
                        "duration_weight_total_ms": _nonnegative(
                            record.get("duration_weight_total_ms", 0),
                            "duration_weight_total_ms",
                        ),
                        "duration_weight_complete": True,
                        "duration_weight_source": "openai_turn_started_at_completed_at",
                        "duration_weight_resolution_ms": 1000,
                        "ledger_turn_count": _nonnegative(
                            record.get("ledger_turn_count", 0), "ledger_turn_count"
                        ),
                        "reported_root_turn_count": _nonnegative(
                            record.get("reported_root_turn_count", 0),
                            "reported_root_turn_count",
                        ),
                        "missing_turn_count": 0,
                    }
                )
            else:
                normalized_record.update(
                    {
                        "session_weight": 1,
                        "session_weight_total": _nonnegative(
                            record.get("session_weight_total", 0), "session_weight_total"
                        ),
                    }
                )
            normalized_sessions.append(normalized_record)
        normalized_sessions.sort(key=lambda record: record["session_id"])
        session_total = sum(
            record["session_allocated_cost_nanos"] for record in normalized_sessions
        )
        if session_total != _nonnegative(
            evidence.get("allocated_cost_nanos", 0), "allocated_cost_nanos"
        ):
            raise RetryableWorkerError(
                "Per-session container amounts do not sum to the customer allocation."
            )

        canonical_sessions = [
            {
                **record,
                "session_created_at": record["session_created_at"].isoformat(),
            }
            for record in normalized_sessions
        ]
        digest_payload = {
            "policy_version": POLICY_VERSION,
            "project_id": project_id,
            "billing_subject_id": billing_subject_id,
            "cost_day": active_day,
            "component_key": str(evidence.get("component_key") or component or ""),
            "provider_row_index": evidence.get("provider_row_index"),
            "line_item": evidence.get("line_item"),
            "provider_amount_nanos": evidence.get("provider_amount_nanos"),
            "provider_quantity": evidence.get("provider_quantity"),
            "provider_quantity_unit": evidence.get("provider_quantity_unit"),
            "customer_weight_total": evidence.get("customer_weight_total"),
            "weight_unit": evidence.get("weight_unit"),
            "weight_source": evidence.get("weight_source"),
            "weight_resolution_ms": evidence.get("weight_resolution_ms"),
            "sessions": canonical_sessions,
        }
        evidence_set_id = hashlib.sha256(
            json.dumps(digest_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        evidence_collection = state_ref.collection("container_session_evidence")
        for record in normalized_sessions:
            session_hash = hashlib.sha256(record["session_id"].encode("utf-8")).hexdigest()[:24]
            document_id = f"{evidence_set_id[:32]}_{session_hash}"
            pending_writes.append(
                (
                    evidence_collection.document(document_id),
                    {
                        "schema_version": 2 if duration_weighted else 1,
                        "policy_version": POLICY_VERSION,
                        "evidence_set_id": evidence_set_id,
                        "allocation_state_id": state_ref.id,
                        "project_id": project_id,
                        "allocation_basis": evidence.get("allocation_basis"),
                        "customer_weight": _nonnegative(
                            evidence.get("customer_weight", 0), "customer_weight"
                        ),
                        "component_key": str(evidence.get("component_key") or component or ""),
                        **record,
                    },
                )
            )
        evidence["session_evidence"] = {
            "storage": "openai_cost_allocations_child_collection",
            "subcollection": "container_session_evidence",
            "parent_document_id": state_ref.id,
            "evidence_set_id": evidence_set_id,
            "document_count": len(normalized_sessions),
            **(
                {"duration_weight_total_ms": customer_weight_total}
                if duration_weighted
                else {"session_weight_total": customer_weight_total}
            ),
            "allocated_cost_nanos_total": session_total,
            "sha256": evidence_set_id,
        }
        output.append(evidence)

    for offset in range(0, len(pending_writes), 450):
        try:
            batch = client.batch()
            for document_ref, payload in pending_writes[offset : offset + 450]:
                batch.set(document_ref, payload)
            batch.commit()
        except Exception as exc:
            raise RetryableWorkerError(
                "Failed to persist container allocation session evidence."
            ) from exc
    return output


def _run_firestore_transaction(client: Any, operation: Callable[[Any], Any]) -> Any:
    from google.cloud import firestore

    transaction = client.transaction()

    @firestore.transactional
    def run(transaction: Any) -> Any:
        return operation(transaction)

    return run(transaction)


def _nonnegative(value: Any, field: str) -> int:
    try:
        return nonnegative_int(value, field_name=field)
    except ValueError as exc:
        raise RetryableWorkerError(f"Invalid {field} in OpenAI cost allocation.") from exc


def _signed_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise RetryableWorkerError(f"Invalid {field} in OpenAI cost allocation.")
    return value


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _billing_period(value: datetime) -> tuple[str, datetime, datetime]:
    start = datetime(value.year, value.month, 1, tzinfo=timezone.utc)
    end = datetime(value.year + 1, 1, 1, tzinfo=timezone.utc) if value.month == 12 else datetime(value.year, value.month + 1, 1, tzinfo=timezone.utc)
    return start.strftime("%Y-%m"), start, end
