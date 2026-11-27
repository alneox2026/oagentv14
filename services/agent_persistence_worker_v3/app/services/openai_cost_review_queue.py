"""Durable, auditable review cases for unresolved OpenAI cost allocations."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from google.cloud import firestore

from common.firestore import get_transaction_document_snapshot
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client


_MANUAL_REVIEW_REASONS = {
    "openai_project_exclusivity_unconfirmed",
    "unrecognized_provider_cost_line_item",
    "provider_model_unmatched",
    "container_size_unrecognized",
    "non_agents_api_cost_source",
    "manual_review_missing_billing_records",
    "manual_review_provider_usage",
    "customer_wallet_identity_unresolved",
    "session_owner_conflict",
    "provider_token_quantity_invalid",
    "container_duration_attribution_incomplete",
    "container_duration_weight_evidence_incomplete",
}


class OpenAICostReviewQueue:
    """Upsert daily allocation issues without changing customer wallet balances."""

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client

    def sync_day(
        self,
        *,
        project_id: str,
        daily_document_id: str,
        day_start: datetime,
        now: datetime,
        source_status: str,
        provider_cost_mature: bool,
        local_estimate_nanos: int,
        unallocated_cost_nanos: int,
        line_item_evidence: list[dict[str, Any]],
        adjustment_summary: dict[str, Any],
    ) -> dict[str, Any]:
        """Persist current issues and resolve only issues absent from mature evidence."""
        day = _as_utc(day_start)
        current_time = _as_utc(now)
        specs = _build_case_specs(
            project_id=project_id,
            day=day,
            source_status=source_status,
            provider_cost_mature=provider_cost_mature,
            local_estimate_nanos=local_estimate_nanos,
            unallocated_cost_nanos=unallocated_cost_nanos,
            line_item_evidence=line_item_evidence,
            adjustment_summary=adjustment_summary,
        )
        client = self._firestore_client_factory()
        cases = client.collection(self._settings.openai_cost_review_cases_collection)
        active_ids: set[str] = set()
        for spec in specs:
            case_id = _case_id(project_id, day, spec["case_key"])
            active_ids.add(case_id)
            self._upsert_case(
                client=client,
                cases=cases,
                case_id=case_id,
                daily_document_id=daily_document_id,
                day=day,
                now=current_time,
                spec=spec,
                provider_cost_mature=provider_cost_mature,
            )

        # A missing issue is evidence of resolution only after the provider
        # bucket has passed its maturity window and this day was reconciled.
        if provider_cost_mature:
            existing_cases = cases.where("daily_document_id", "==", daily_document_id).stream()
            for snapshot in existing_cases:
                if snapshot.id in active_ids:
                    continue
                data = snapshot.to_dict() or {}
                if data.get("status") in {"resolved", "waived"}:
                    continue
                self._resolve_from_reconciliation(
                    client=client,
                    cases=cases,
                    case_id=snapshot.id,
                    now=current_time,
                    daily_document_id=daily_document_id,
                )

        statuses = [_state_for_spec(spec, day, current_time, provider_cost_mature,
                                    self._settings.openai_cost_review_retry_window_days)
                    for spec in specs]
        retry_pending_count = sum(state == "retry_pending" for state in statuses)
        manual_review_count = sum(state == "manual_review" for state in statuses)
        awaiting_maturity_count = sum(state == "awaiting_provider_maturity" for state in statuses)
        return {
            "collection": self._settings.openai_cost_review_cases_collection,
            "daily_document_id": daily_document_id,
            "open_case_count": len(specs),
            "retry_pending_count": retry_pending_count,
            "manual_review_count": manual_review_count,
            "awaiting_provider_maturity_count": awaiting_maturity_count,
            "alertable_case_count": retry_pending_count + manual_review_count,
            "unallocated_cost_nanos": max(0, int(unallocated_cost_nanos)),
            "retry_window_days": self._settings.openai_cost_review_retry_window_days,
            "source_readiness": source_status,
            "case_absence_resolution_enabled": provider_cost_mature,
        }

    def record_operator_retry(
        self,
        *,
        case_id: str,
        request_id: str,
        actor: str,
        note: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Append an IAM-protected retry request; never directly alter a wallet."""
        if not _is_safe_document_id(case_id):
            raise ValueError("case_id must be a 64-character lowercase SHA-256 identifier.")
        request_key = request_id.strip()
        actor_name = actor.strip()
        action_note = note.strip()
        if not request_key or len(request_key) > 200:
            raise ValueError("request_id must contain 1 through 200 characters.")
        if not actor_name or len(actor_name) > 200:
            raise ValueError("actor must contain 1 through 200 characters.")
        if not action_note or len(action_note) > 2000:
            raise ValueError("note must contain 1 through 2000 characters.")

        client = self._firestore_client_factory()
        case_ref = client.collection(self._settings.openai_cost_review_cases_collection).document(case_id)
        action_id = hashlib.sha256(request_key.encode("utf-8")).hexdigest()
        action_ref = case_ref.collection("actions").document(action_id)
        action_time = _as_utc(now or datetime.now(timezone.utc))
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _record(transaction: Any) -> dict[str, Any]:
            case_snapshot = get_transaction_document_snapshot(transaction, case_ref)
            if not case_snapshot.exists:
                raise KeyError("OpenAI cost review case was not found.")
            action_snapshot = get_transaction_document_snapshot(transaction, action_ref)
            if action_snapshot.exists:
                action_data = action_snapshot.to_dict() or {}
                if (
                    action_data.get("action") != "operator_retry_requested"
                    or action_data.get("request_id") != request_key
                    or action_data.get("declared_actor") != actor_name
                    or action_data.get("note") != action_note
                ):
                    raise ValueError("request_id was already used for a different review action.")
                return {"case_id": case_id, "action_id": action_id, "duplicate": True}
            case_data = case_snapshot.to_dict() or {}
            if case_data.get("status") in {"resolved", "waived"}:
                raise ValueError("Resolved review cases cannot be retried.")
            try:
                cost_day = date.fromisoformat(str(case_data.get("cost_day", "")))
            except ValueError as exc:
                raise ValueError("Review case has no valid UTC cost day and cannot be retried.") from exc
            lookback_start = action_time.date() - timedelta(
                days=self._settings.openai_cost_reconciliation_lookback_days
            )
            if cost_day < lookback_start or cost_day >= action_time.date():
                raise ValueError(
                    "Review case is outside the configured OpenAI Costs API lookback. "
                    "Increase the lookback before retrying this case."
                )
            transaction.set(
                action_ref,
                {
                    "action": "operator_retry_requested",
                    "request_id": request_key,
                    "declared_actor": actor_name,
                    "note": action_note,
                    "created_at": action_time,
                    "execution": "reruns_provider_reconciliation; no wallet override",
                },
            )
            transaction.set(
                case_ref,
                {
                    "status": "retry_requested",
                    "operator_retry_requested_at": action_time,
                    "next_retry_at": action_time,
                    "updated_at": action_time,
                },
                merge=True,
            )
            return {
                "case_id": case_id,
                "action_id": action_id,
                "daily_document_id": case_data.get("daily_document_id"),
                "duplicate": False,
            }

        return _record(transaction)

    def record_operator_waiver(
        self,
        *,
        case_id: str,
        request_id: str,
        actor: str,
        note: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Close a manual case as intentionally unallocated, without wallet writes."""
        if not _is_safe_document_id(case_id):
            raise ValueError("case_id must be a 64-character lowercase SHA-256 identifier.")
        request_key = request_id.strip()
        actor_name = actor.strip()
        action_note = note.strip()
        if not request_key or len(request_key) > 200:
            raise ValueError("request_id must contain 1 through 200 characters.")
        if not actor_name or len(actor_name) > 200:
            raise ValueError("actor must contain 1 through 200 characters.")
        if not action_note or len(action_note) > 2000:
            raise ValueError("note must contain 1 through 2000 characters.")

        client = self._firestore_client_factory()
        case_ref = client.collection(self._settings.openai_cost_review_cases_collection).document(case_id)
        action_id = hashlib.sha256(request_key.encode("utf-8")).hexdigest()
        action_ref = case_ref.collection("actions").document(action_id)
        action_time = _as_utc(now or datetime.now(timezone.utc))
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _record(transaction: Any) -> dict[str, Any]:
            case_snapshot = get_transaction_document_snapshot(transaction, case_ref)
            if not case_snapshot.exists:
                raise KeyError("OpenAI cost review case was not found.")
            action_snapshot = get_transaction_document_snapshot(transaction, action_ref)
            if action_snapshot.exists:
                action_data = action_snapshot.to_dict() or {}
                if (
                    action_data.get("action") != "operator_accepted_unallocated_no_charge"
                    or action_data.get("request_id") != request_key
                    or action_data.get("declared_actor") != actor_name
                    or action_data.get("note") != action_note
                ):
                    raise ValueError("request_id was already used for a different review action.")
                return {"case_id": case_id, "action_id": action_id, "duplicate": True}

            case_data = case_snapshot.to_dict() or {}
            if case_data.get("status") != "manual_review":
                raise ValueError("Only manual-review cases can be accepted as intentionally unallocated.")

            transaction.set(
                action_ref,
                {
                    "action": "operator_accepted_unallocated_no_charge",
                    "request_id": request_key,
                    "declared_actor": actor_name,
                    "note": action_note,
                    "created_at": action_time,
                    "from_status": "manual_review",
                    "to_status": "waived",
                    "wallet_override": False,
                    "customer_wallet_adjustment": "none; provider cost remains unallocated",
                    "daily_document_id": case_data.get("daily_document_id"),
                    "category": case_data.get("category"),
                    "scope_key": case_data.get("scope_key"),
                    "reason_codes": case_data.get("reason_codes", []),
                    "amount_nanos_held": case_data.get("amount_nanos_held", 0),
                    "amount_basis": case_data.get("amount_basis"),
                    "issue_fingerprint": case_data.get("issue_fingerprint"),
                    "source_evidence": case_data.get("source_evidence", {}),
                },
            )
            transaction.set(
                case_ref,
                {
                    "status": "waived",
                    "waived_at": action_time,
                    "resolution": "operator_accepted_unallocated_no_charge",
                    "resolution_note": action_note,
                    "resolved_by_declared_actor": actor_name,
                    "waived_issue_fingerprint": case_data.get("issue_fingerprint"),
                    "next_retry_at": None,
                    "updated_at": action_time,
                },
                merge=True,
            )
            return {
                "case_id": case_id,
                "action_id": action_id,
                "daily_document_id": case_data.get("daily_document_id"),
                "duplicate": False,
            }

        return _record(transaction)

    def global_status_snapshot(self, *, now: datetime) -> dict[str, Any]:
        """Return bounded existence checks so old cases keep the alert active."""
        client = self._firestore_client_factory()
        cases = client.collection(
            self._settings.openai_cost_review_cases_collection
        )
        escalated_count = self._escalate_overdue_cases(
            client=client,
            cases=cases,
            now=_as_utc(now),
        )
        states = {}
        for state in ("retry_pending", "retry_requested", "manual_review"):
            states[state] = next(iter(cases.where("status", "==", state).limit(1).stream()), None) is not None
        return {
            "collection": self._settings.openai_cost_review_cases_collection,
            "has_retry_pending_cases": states["retry_pending"] or states["retry_requested"],
            "has_manual_review_cases": states["manual_review"],
            "has_alertable_cases": any(states.values()),
            "overdue_cases_escalated_this_run": escalated_count,
            "status_query_is_existence_only": True,
        }

    def get_case_status(self, case_id: str) -> dict[str, Any] | None:
        if not _is_safe_document_id(case_id):
            raise ValueError("case_id must be a 64-character lowercase SHA-256 identifier.")
        snapshot = self._firestore_client_factory().collection(
            self._settings.openai_cost_review_cases_collection
        ).document(case_id).get()
        if not snapshot.exists:
            return None
        data = snapshot.to_dict() or {}
        return {
            "case_id": case_id,
            "status": data.get("status"),
            "category": data.get("category"),
            "cost_day": data.get("cost_day"),
            "reason_codes": data.get("reason_codes", []),
            "amount_nanos_held": data.get("amount_nanos_held", 0),
            "amount_basis": data.get("amount_basis"),
            "daily_document_id": data.get("daily_document_id"),
            "resolution": data.get("resolution"),
            "resolution_note": data.get("resolution_note"),
            "resolved_by_declared_actor": data.get("resolved_by_declared_actor"),
            "updated_at": data.get("updated_at"),
        }

    def _escalate_overdue_cases(self, *, client: Any, cases: Any, now: datetime) -> int:
        """Move a bounded page of expired automatic retries to manual review."""
        due_cases = cases.where("status", "==", "retry_pending").where(
            "automatic_retry_until", "<=", now
        ).limit(100)
        escalated = 0
        for snapshot in due_cases.stream():
            case_ref = cases.document(snapshot.id)
            transaction = client.transaction(max_attempts=5)

            @firestore.transactional
            def _escalate(transaction: Any) -> bool:
                current = get_transaction_document_snapshot(transaction, case_ref)
                if not current.exists:
                    return False
                data = current.to_dict() or {}
                if data.get("status") != "retry_pending":
                    return False
                deadline = _as_utc(data.get("automatic_retry_until"))
                if deadline > now:
                    return False
                attempt = max(1, int(data.get("reconciliation_attempt_count", 1)))
                action_ref = case_ref.collection("actions").document(
                    f"retry-window-expired-{attempt}"
                )
                action_snapshot = get_transaction_document_snapshot(transaction, action_ref)
                transaction.set(
                    case_ref,
                    {
                        "status": "manual_review",
                        "escalated_at": now,
                        "updated_at": now,
                        "next_retry_at": None,
                        "escalation_reason": "automatic_retry_window_expired",
                    },
                    merge=True,
                )
                if not action_snapshot.exists:
                    transaction.set(
                        action_ref,
                        {
                            "action": "automatic_retry_window_expired",
                            "from_status": "retry_pending",
                            "to_status": "manual_review",
                            "created_at": now,
                            "actor": "system_review_queue_sweeper",
                        },
                    )
                return True

            if _escalate(transaction):
                escalated += 1
        return escalated

    def _upsert_case(
        self,
        *,
        client: Any,
        cases: Any,
        case_id: str,
        daily_document_id: str,
        day: datetime,
        now: datetime,
        spec: dict[str, Any],
        provider_cost_mature: bool,
    ) -> None:
        case_ref = cases.document(case_id)
        retry_window_days = self._settings.openai_cost_review_retry_window_days
        state = _state_for_spec(spec, day, now, provider_cost_mature, retry_window_days)
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _write(transaction: Any) -> None:
            snapshot = get_transaction_document_snapshot(transaction, case_ref)
            existing = snapshot.to_dict() or {}
            previous_state = existing.get("status")
            opened_at = _as_utc(existing.get("opened_at") or now)
            attempt = int(existing.get("reconciliation_attempt_count", 0)) + 1
            waiver_still_applies = (
                previous_state == "waived"
                and existing.get("waived_issue_fingerprint") == spec["issue_fingerprint"]
            )
            effective_state = "waived" if waiver_still_applies else state
            action_kind = _transition_action(previous_state, effective_state, snapshot.exists)
            action_ref = None
            action_exists = True
            if action_kind:
                event_id = hashlib.sha256(
                    f"{action_kind}:{case_id}:{attempt}:{now.isoformat()}".encode("utf-8")
                ).hexdigest()
                action_ref = case_ref.collection("actions").document(event_id)
                action_exists = get_transaction_document_snapshot(transaction, action_ref).exists
            payload = {
                "schema_version": 1,
                "case_id": case_id,
                "project_scope": spec["project_id"],
                "cost_day": day.date().isoformat(),
                "daily_document_id": daily_document_id,
                "category": spec["category"],
                "scope_key": spec["scope_key"],
                "status": effective_state,
                "retry_class": spec["retry_class"],
                "reason_codes": spec["reason_codes"],
                "description": spec["description"],
                "amount_nanos_held": spec["amount_nanos_held"],
                "amount_basis": spec["amount_basis"],
                "amount_nanos_held_is_non_additive": True,
                "source_evidence": spec["source_evidence"],
                "issue_fingerprint": spec["issue_fingerprint"],
                "waived_issue_fingerprint": (
                    existing.get("waived_issue_fingerprint") if waiver_still_applies else None
                ),
                "opened_at": opened_at,
                "last_seen_at": now,
                "last_attempted_at": now,
                "next_retry_at": now + timedelta(days=1) if effective_state == "retry_pending" else None,
                "automatic_retry_until": day + timedelta(days=retry_window_days),
                "reconciliation_attempt_count": attempt,
                "operator_retry_requested_at": None,
                "updated_at": now,
                "resolution_policy": "mature_reconciliation_or_audited_operator_waiver_without_wallet_change",
            }
            if previous_state == "waived" and not waiver_still_applies:
                payload.update(
                    {
                        "resolution": None,
                        "resolution_note": None,
                        "resolved_by_declared_actor": None,
                        "waived_at": None,
                    }
                )
            transaction.set(case_ref, payload, merge=True)
            if action_kind and action_ref is not None and not action_exists:
                transaction.set(
                    action_ref,
                    {
                        "action": action_kind,
                        "from_status": previous_state,
                        "to_status": effective_state,
                        "reason_codes": spec["reason_codes"],
                        "amount_nanos_held": spec["amount_nanos_held"],
                        "created_at": now,
                        "actor": "system_reconciliation",
                    },
                )

        _write(transaction)

    def _resolve_from_reconciliation(
        self,
        *,
        client: Any,
        cases: Any,
        case_id: str,
        now: datetime,
        daily_document_id: str,
    ) -> None:
        case_ref = cases.document(case_id)
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _resolve(transaction: Any) -> None:
            snapshot = get_transaction_document_snapshot(transaction, case_ref)
            if not snapshot.exists:
                return
            data = snapshot.to_dict() or {}
            if data.get("status") == "resolved":
                return
            attempt = max(1, int(data.get("reconciliation_attempt_count", 1)))
            action_ref = case_ref.collection("actions").document(
                f"resolved-by-reconciliation-{attempt}"
            )
            action_snapshot = get_transaction_document_snapshot(transaction, action_ref)
            transaction.set(
                case_ref,
                {
                    "status": "resolved",
                    "resolved_at": now,
                    "resolution": "issue_absent_in_mature_reconciliation",
                    "resolved_by_daily_document_id": daily_document_id,
                    "updated_at": now,
                    "next_retry_at": None,
                    "resolution_note": None,
                    "resolved_by_declared_actor": None,
                    "waived_at": None,
                    "waived_issue_fingerprint": None,
                },
                merge=True,
            )
            if not action_snapshot.exists:
                transaction.set(
                    action_ref,
                    {
                        "action": "automatically_resolved",
                        "from_status": data.get("status"),
                        "to_status": "resolved",
                        "reason": "issue_absent_in_mature_reconciliation",
                        "daily_document_id": daily_document_id,
                        "created_at": now,
                        "actor": "system_reconciliation",
                    },
                )

        _resolve(transaction)


def _build_case_specs(
    *,
    project_id: str,
    day: datetime,
    source_status: str,
    provider_cost_mature: bool,
    local_estimate_nanos: int,
    unallocated_cost_nanos: int,
    line_item_evidence: list[dict[str, Any]],
    adjustment_summary: dict[str, Any],
) -> list[dict[str, Any]]:
    specs: dict[str, dict[str, Any]] = {}

    def add(
        *,
        category: str,
        scope_key: str,
        reasons: list[str],
        amount_nanos: int,
        amount_basis: str,
        description: str,
        evidence: dict[str, Any],
    ) -> None:
        case_key = f"{category}:{scope_key}"
        normalized_reasons = sorted({str(reason) for reason in reasons if str(reason)}) or [
            "provider_cost_component_not_verified"
        ]
        retry_class = _retry_class(normalized_reasons)
        specs[case_key] = {
            "case_key": case_key,
            "project_id": project_id,
            "category": category,
            "scope_key": scope_key,
            "reason_codes": normalized_reasons,
            "retry_class": retry_class,
            "amount_nanos_held": max(0, int(amount_nanos)),
            "amount_basis": amount_basis,
            "description": description,
            "source_evidence": evidence,
            "issue_fingerprint": _issue_fingerprint(
                category=category,
                scope_key=scope_key,
                reason_codes=normalized_reasons,
                amount_nanos_held=max(0, int(amount_nanos)),
                source_evidence=evidence,
            ),
        }

    if source_status not in {"ready", "allocation_disabled", ""}:
        held = max(0, int(unallocated_cost_nanos))
        if source_status == "provider_costs_missing_for_activity":
            held = max(held, int(local_estimate_nanos))
        add(
            category="daily_source_readiness",
            scope_key=source_status,
            reasons=[source_status],
            amount_nanos=held,
            amount_basis=(
                "local_model_estimate"
                if source_status == "provider_costs_missing_for_activity"
                else "unallocated_provider_cost_or_estimate"
            ),
            description="Daily source data is incomplete or not safe for customer allocation.",
            evidence={"source_readiness": source_status},
        )

    for row in line_item_evidence:
        if row.get("allocation_status") in {"allocated", "zero_amount_after_nanos_rounding"}:
            continue
        amount = max(0, int(row.get("provider_amount_nanos", 0)))
        if amount <= 0:
            continue
        source = str(row.get("api_source") or "unknown")
        line_item = str(row.get("line_item") or "unknown")
        scope_key = f"{source}:{line_item}"
        reason = str(row.get("allocation_reason") or "provider_cost_component_not_verified")
        add(
            category="provider_line_item",
            scope_key=scope_key,
            reasons=[reason],
            amount_nanos=amount,
            amount_basis="provider_line_item_cost",
            description="A positive provider line item did not pass its allocation checks.",
            evidence={
                "api_source": source,
                "line_item": line_item,
                "provider_amount_nanos": amount,
                "provider_quantity": row.get("provider_quantity"),
                "provider_quantity_unit": row.get("provider_quantity_unit"),
                "allocation_reason": reason,
                "component_key": row.get("component_key"),
            },
        )

    for component in adjustment_summary.get("unresolved_components", []):
        if not isinstance(component, dict):
            continue
        component_key = str(component.get("component_key") or "unknown")
        reasons = component.get("issues") if isinstance(component.get("issues"), list) else []
        held = int(component.get("allocated_cost_nanos_held", 0)) + int(
            component.get("provisional_cost_nanos_held", 0)
        )
        add(
            category="customer_component_trueup",
            scope_key=component_key,
            reasons=[str(reason) for reason in reasons],
            amount_nanos=held,
            amount_basis="held_provider_actual_plus_provisional_component",
            description="One or more customer shares for this verified component remain unapplied.",
            evidence={
                "component_key": component_key,
                "component_status": component.get("status"),
                "issues": reasons,
                "held_provider_cost_nanos": component.get("allocated_cost_nanos_held", 0),
                "held_provisional_cost_nanos": component.get("provisional_cost_nanos_held", 0),
                "daily_document_id_required_for_customer_weight_detail": True,
            },
        )

    # Expected reporting grace is visible in the durable queue but is not an
    # alert until the configured provider maturity delay has elapsed.
    if not provider_cost_mature and (local_estimate_nanos > 0 or unallocated_cost_nanos > 0):
        add(
            category="provider_cost_maturity",
            scope_key="awaiting_settlement_delay",
            reasons=["awaiting_provider_cost_maturity"],
            amount_nanos=max(0, int(unallocated_cost_nanos)),
            amount_basis="provider_cost_not_yet_mature",
            description="The daily provider bucket has not completed its configured reporting grace period.",
            evidence={"provider_cost_mature": False},
        )
    return [specs[key] for key in sorted(specs)]


def _state_for_spec(
    spec: dict[str, Any],
    day: datetime,
    now: datetime,
    provider_cost_mature: bool,
    retry_window_days: int,
) -> str:
    if spec["category"] == "provider_cost_maturity":
        return "awaiting_provider_maturity"
    if spec["retry_class"] == "manual_review":
        return "manual_review"
    if not provider_cost_mature:
        return "awaiting_provider_maturity"
    if now <= day + timedelta(days=retry_window_days):
        return "retry_pending"
    return "manual_review"


def _retry_class(reasons: list[str]) -> str:
    normalized = {reason.strip().lower() for reason in reasons}
    if normalized & _MANUAL_REVIEW_REASONS:
        return "manual_review"
    retry_prefixes = (
        "pending_",
        "web_search_",
        "container_session_",
        "input_uncached_tokens_missing_",
        "input_cached_tokens_missing_",
        "output_tokens_missing_",
        "cache_write_proxy_tokens_missing_",
    )
    retry_reasons = {
        "provider_costs_missing_for_activity",
        "customer_turn_settlement_incomplete",
        "model_usage_attribution_incomplete",
        "provisional_component_breakdown_incomplete",
        "customer_component_weight_missing",
        "provider_resource_usage_attribution_incomplete",
        "wallet_adjustment_retryable_failure",
        "container_session_evidence_persistence_failed",
        "provider_token_quantity_mismatch",
        "unallocated_no_customer_weight",
        "provider_cost_row_missing_for_assessed_component",
        "provider_cost_row_missing_for_local_activity",
        "container_provider_cost_row_missing_for_local_activity",
        "provider_cost_component_not_verified",
    }
    if all(
        reason in retry_reasons or reason.startswith(retry_prefixes)
        for reason in normalized
    ):
        return "automatic_retry"
    # Unknown conditions stay quarantined until an explicit policy is added.
    return "manual_review"


def _case_id(project_id: str, day: datetime, case_key: str) -> str:
    return hashlib.sha256(
        f"{project_id}:{day.date().isoformat()}:{case_key}".encode("utf-8")
    ).hexdigest()


def _issue_fingerprint(
    *,
    category: str,
    scope_key: str,
    reason_codes: list[str],
    amount_nanos_held: int,
    source_evidence: dict[str, Any],
) -> str:
    canonical_issue = json.dumps(
        {
            "category": category,
            "scope_key": scope_key,
            "reason_codes": sorted(set(reason_codes)),
            "amount_nanos_held": amount_nanos_held,
            "source_evidence": source_evidence,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical_issue.encode("utf-8")).hexdigest()


def _transition_action(previous_state: Any, next_state: str, exists: bool) -> str | None:
    if not exists:
        return "opened"
    if previous_state == next_state:
        return None
    if previous_state in {"resolved", "waived"}:
        return "automatically_reopened"
    if next_state == "manual_review":
        return "escalated_to_manual_review"
    return f"state_transition_{previous_state or 'unknown'}_to_{next_state}"


def _is_safe_document_id(value: str) -> bool:
    return len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def _as_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return datetime.now(timezone.utc)
