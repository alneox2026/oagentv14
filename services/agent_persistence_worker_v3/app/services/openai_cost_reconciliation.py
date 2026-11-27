"""Import daily OpenAI provider costs and optionally allocate them to wallets."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, time as datetime_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from common.openai_cost_allocation import (
    POLICY_VERSION,
    allocate_integer,
    container_size_for_line_item,
    cost_line_item_weight_kind,
    item_weight,
    line_item_model,
    model_item_weight,
    usd_to_nanos,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client
from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
    OpenAICostWalletAdjustmentService,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_review_queue import (
    OpenAICostReviewQueue,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
    OpenAICostAdjustmentWorkQueue,
)
from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
    BIGQUERY_ALLOCATION_POLICY_VERSION,
    BigQueryCostAllocationService,
    BigQueryUsageAggregationService,
    BigQueryUsageExportService,
)

OPENAI_COSTS_URL = "https://api.openai.com/v1/organization/costs"
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class OpenAICostReconciliationResult:
    status: str
    reconciled_days: int = 0
    provider_cost_usd: float = 0.0
    agents_api_cost_usd: float = 0.0
    local_estimate_usd: float = 0.0


class OpenAICostReconciliationService:
    """Fetch and persist daily provider actuals alongside local model estimates."""

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
        http_client: httpx.Client | None = None,
        now: Callable[[], datetime] | None = None,
        wallet_adjustment_service: OpenAICostWalletAdjustmentService | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._http_client = http_client
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._wallet_adjustment_service = wallet_adjustment_service or OpenAICostWalletAdjustmentService(
            firestore_client_factory=self._firestore_client_factory
        )
        self._review_queue = OpenAICostReviewQueue(
            firestore_client_factory=self._firestore_client_factory
        )
        self._adjustment_work_queue = OpenAICostAdjustmentWorkQueue(
            firestore_client_factory=self._firestore_client_factory,
            wallet_adjustment_service=self._wallet_adjustment_service,
        )
        self._bigquery_usage_export = BigQueryUsageExportService(
            firestore_client_factory=self._firestore_client_factory
        )
        self._bigquery_usage_aggregation = BigQueryUsageAggregationService()
        self._bigquery_cost_allocator = BigQueryCostAllocationService()

    async def reconcile(self) -> OpenAICostReconciliationResult:
        return await asyncio.to_thread(self.reconcile_sync)

    def reconcile_sync(self) -> OpenAICostReconciliationResult:
        if not self._settings.openai_cost_reconciliation_enabled:
            return OpenAICostReconciliationResult("disabled")
        if not _is_openai_project_id(self._settings.openai_project_id):
            raise RetryableWorkerError(
                "OpenAI Costs API reconciliation requires OPENAI_PROJECT_ID to be the dedicated proj_... API ID."
            )
        settlement_delay_hours = self._settings.openai_cost_allocation_settlement_delay_hours
        if (
            isinstance(settlement_delay_hours, bool)
            or not isinstance(settlement_delay_hours, int)
            or not 0 <= settlement_delay_hours <= 168
        ):
            raise RetryableWorkerError(
                "OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS must be a whole number from 0 through 168."
            )
        retry_window_days = self._settings.openai_cost_review_retry_window_days
        configured_lookback_days = self._settings.openai_cost_reconciliation_lookback_days
        if (
            isinstance(retry_window_days, bool)
            or not isinstance(retry_window_days, int)
            or not 1 <= retry_window_days <= 180
            or (
                self._settings.openai_cost_allocation_enabled
                and retry_window_days > configured_lookback_days
            )
        ):
            raise RetryableWorkerError(
                "OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS must be a whole number from 1 through 180 "
                "and no greater than OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS."
            )
        now = self._now().astimezone(timezone.utc)
        if self._settings.openai_cost_allocation_enabled:
            self._emit_review_queue_status(now)
        api_key = os.getenv("OPENAI_ADMIN_API_KEY", "").strip()
        if not api_key:
            raise RetryableWorkerError(
                "OpenAI daily cost reconciliation is enabled but OPENAI_ADMIN_API_KEY is not configured."
            )

        end = datetime.combine(now.date(), datetime_time.min, tzinfo=timezone.utc)
        lookback_days = max(1, min(180, self._settings.openai_cost_reconciliation_lookback_days))
        start = end - timedelta(days=lookback_days)
        client = self._http_client or httpx.Client(timeout=httpx.Timeout(30.0, connect=5.0))
        owns_client = self._http_client is None
        try:
            buckets = self._fetch_buckets(client, api_key, start, end)
        finally:
            if owns_client:
                client.close()
        firestore = self._firestore_client_factory()
        provider_totals = Decimal("0")
        agents_api_totals = Decimal("0")
        local_totals = Decimal("0")
        days_written = 0
        for bucket_start, rows in sorted(buckets.items()):
            day_start = datetime.fromtimestamp(bucket_start, tz=timezone.utc)
            day_end = day_start + timedelta(days=1)
            aggregation_mode = self._settings.openai_cost_aggregation_mode
            authoritative_bigquery = aggregation_mode == "bigquery"
            if authoritative_bigquery:
                # The authoritative mode intentionally does not construct the
                # per-customer usage map in the worker. BigQuery computes the
                # denominator and streams exact targets into the bounded work
                # queue below.
                usage_by_subject: dict[str, dict[str, Any]] = {}
                local_nanos = 0
                source_status = "bigquery_sources_not_ready"
            else:
                usage_by_subject, local_nanos, source_status = self._billing_usage_for_day(
                    firestore, day_start, day_end
                )
            bigquery_shadow: dict[str, Any] = {"status": "disabled"}
            bigquery_allocation: dict[str, Any] = {"status": "disabled"}
            bigquery_customer_rows = None
            bigquery_allocation_summary: dict[str, Any] | None = None
            bigquery_ready = False
            if aggregation_mode in {"bigquery_shadow", "bigquery"}:
                try:
                    mirrored_rows = self._bigquery_usage_export.mirror_provider_cost_rows(
                        cost_day=day_start.date(),
                        rows=rows,
                        reconciled_at=now,
                    )
                    source_exports = self._bigquery_usage_export.export_daily_allocation_sources(
                        day_start.date()
                    )
                    if self._bigquery_usage_export.has_pending_for_day(day_start.date()):
                        state = {
                            "status": "waiting_for_usage_export",
                            "provider_cost_rows_mirrored": mirrored_rows,
                            "source_exports": source_exports,
                            "wallet_charging_source": "firestore"
                            if not authoritative_bigquery
                            else "not_ready",
                        }
                        if authoritative_bigquery:
                            bigquery_allocation = state
                            source_status = "pending_bigquery_usage_export"
                        else:
                            bigquery_shadow = state
                        LOGGER.info(
                            "worker_bigquery_usage_waiting_for_export",
                            extra={"payload": {"event": "worker_bigquery_usage_waiting_for_export", "cost_day": day_start.date().isoformat(), **state}},
                        )
                    else:
                        aggregate_result = self._bigquery_usage_aggregation.refresh_day(
                            day_start.date()
                        )
                        local_nanos = _as_nonnegative_int(
                            aggregate_result.get("local_estimate_nanos")
                        )
                        source_status = "ready"
                        bigquery_ready = True
                        if (
                            authoritative_bigquery
                            and self._settings.openai_cost_allocation_enabled
                            and self._settings.openai_cost_project_exclusive
                        ):
                            bigquery_allocation_summary, bigquery_customer_rows = (
                                self._bigquery_cost_allocator.allocate_day(
                                    usage_day=day_start.date(),
                                    provider_rows=rows,
                                    source_summary=aggregate_result,
                                )
                            )
                            bigquery_allocation = {
                                **aggregate_result,
                                "provider_cost_rows_mirrored": mirrored_rows,
                                "source_exports": source_exports,
                                "allocation_status": bigquery_allocation_summary.get("status"),
                                "wallet_charging_source": "bigquery",
                            }
                        elif not authoritative_bigquery:
                            local_shadow = _shadow_usage_totals(usage_by_subject)
                            bigquery_shadow = {
                                **aggregate_result,
                            "provider_cost_rows_mirrored": mirrored_rows,
                                "source_exports": source_exports,
                            "local_firestore_reference": local_shadow,
                                "totals_match": _shadow_totals_match(local_shadow, aggregate_result),
                            "wallet_charging_source": "firestore",
                            }
                        if authoritative_bigquery:
                            LOGGER.info(
                                "worker_bigquery_usage_authoritative_allocation",
                                extra={"payload": {"event": "worker_bigquery_usage_authoritative_allocation", "cost_day": day_start.date().isoformat(), **bigquery_allocation}},
                            )
                        else:
                            LOGGER.info(
                                "worker_bigquery_usage_shadow_reconciliation",
                                extra={"payload": {"event": "worker_bigquery_usage_shadow_reconciliation", **bigquery_shadow}},
                            )
                except Exception as exc:
                    if authoritative_bigquery:
                        # Never fall back to the in-memory allocator after an
                        # authoritative query/export failure; doing so would
                        # mix two billing implementations in one deployment.
                        raise RetryableWorkerError(
                            f"BigQuery authoritative reconciliation failed for {day_start.date()}."
                        ) from exc
                    bigquery_shadow = {"status": "retryable_failure", "error_type": type(exc).__name__}
                    LOGGER.exception("worker_bigquery_usage_shadow_reconciliation_failed")
            local_usd = Decimal(local_nanos) / Decimal("1000000000")
            total_usd = sum((row["amount_usd"] for row in rows), Decimal("0"))
            agents_usd = sum(
                (row["amount_usd"] for row in rows if row.get("api_source") == "agents_api"),
                Decimal("0"),
            )
            allocation_source_status = source_status
            if self._settings.openai_cost_allocation_enabled:
                if not self._settings.openai_cost_project_exclusive:
                    allocation_source_status = "openai_project_exclusivity_unconfirmed"
                elif (
                    local_nanos > 0
                    and total_usd == 0
                    and (not authoritative_bigquery or bigquery_ready)
                ):
                    # An empty/zero provider bucket cannot safely prove that
                    # previously assessed usage cost nothing. Costs may arrive
                    # after the first daily import, so defer instead of refunding.
                    allocation_source_status = "provider_costs_missing_for_activity"
            provider_cost_mature = day_end + timedelta(
                hours=self._settings.openai_cost_allocation_settlement_delay_hours
            ) <= now
            provider_totals += total_usd
            agents_api_totals += agents_usd
            local_totals += local_usd
            project_scope = self._settings.openai_project_id
            project_hash = hashlib.sha256(project_scope.encode("utf-8")).hexdigest()[:12]
            document_id = f"{day_start:%Y-%m-%d}_{project_hash}"
            allocations: dict[str, int] = {}
            allocation_notes: dict[str, int] = {}
            allocation_evidence: dict[str, list[dict[str, Any]]] = {}
            line_item_allocation_evidence: list[dict[str, Any]] = []
            web_search_allocation_summary: dict[str, Any] = {}
            container_allocation_summary: dict[str, Any] = {}
            component_statuses: dict[str, dict[str, Any]] = {}
            unallocated_nanos = 0
            if authoritative_bigquery and self._settings.openai_cost_allocation_enabled:
                if allocation_source_status == "openai_project_exclusivity_unconfirmed":
                    unallocated_nanos = sum(usd_to_nanos(row["amount_usd"]) for row in rows)
                    line_item_allocation_evidence = _unallocated_cost_rows(
                        rows, "openai_project_exclusivity_unconfirmed"
                    )
                elif not bigquery_ready:
                    unallocated_nanos = sum(usd_to_nanos(row["amount_usd"]) for row in rows)
                    line_item_allocation_evidence = _unallocated_cost_rows(
                        rows, "bigquery_usage_export_pending"
                    )
                elif bigquery_allocation_summary is not None:
                    (
                        component_statuses,
                        line_item_allocation_evidence,
                        web_search_allocation_summary,
                        container_allocation_summary,
                    ) = _bigquery_allocation_report(
                        bigquery_allocation_summary, day_start.date()
                    )
                    unallocated_nanos = _as_nonnegative_int(
                        bigquery_allocation_summary.get("unallocated_cost_nanos")
                    )
                    container_allocation_summary.update(
                        {
                            "session_evidence_storage": "per_customer_daily_allocation_subcollection",
                            "allocation_state_collection": self._settings.openai_cost_allocations_collection,
                            "session_evidence_subcollection": "container_session_evidence",
                            "cost_day": day_start.date().isoformat(),
                        }
                    )
            elif (
                self._settings.openai_cost_allocation_enabled
                and allocation_source_status
                not in {
                    "provider_costs_missing_for_activity",
                    "openai_project_exclusivity_unconfirmed",
                    "pending_bigquery_usage_export",
                }
            ):
                (
                    allocations,
                    allocation_notes,
                    unallocated_nanos,
                    allocation_evidence,
                    container_allocation_summary,
                    line_item_allocation_evidence,
                    web_search_allocation_summary,
                    component_statuses,
                ) = self._allocate_cost_rows_detailed(rows, usage_by_subject)
                container_allocation_summary["session_evidence_storage"] = (
                    "per_customer_daily_allocation_subcollection"
                )
                container_allocation_summary["allocation_state_collection"] = (
                    self._settings.openai_cost_allocations_collection
                )
                container_allocation_summary["session_evidence_subcollection"] = (
                    "container_session_evidence"
                )
                container_allocation_summary["cost_day"] = day_start.date().isoformat()
            elif allocation_source_status == "openai_project_exclusivity_unconfirmed":
                unallocated_nanos = sum(usd_to_nanos(row["amount_usd"]) for row in rows)
                line_item_allocation_evidence = [
                    {
                        "row_index": row_index,
                        "line_item": row.get("line_item"),
                        "api_source": row.get("api_source"),
                        "provider_amount_nanos": usd_to_nanos(row["amount_usd"]),
                        "provider_quantity": row.get("provider_quantity"),
                        "quantity_unit": row.get("quantity_unit"),
                        "provider_quantity_unit": row.get("provider_quantity_unit"),
                        "allocation_status": "unallocated",
                        "allocation_reason": "openai_project_exclusivity_unconfirmed",
                    }
                    for row_index, row in enumerate(rows)
                ]
                container_allocation_summary = {
                    "policy": "duration_weighted_provider_root_agent_turn_time_proxy",
                    "basis": "sum_openai_root_agent_turn_elapsed_ms_per_active_session_by_size",
                    "weight_unit": "milliseconds",
                    "weight_source": "openai_turn_started_at_completed_at",
                    "weight_resolution_ms": 1000,
                    "weight_is_container_runtime": False,
                    "status": "blocked_project_exclusivity_unconfirmed",
                    "session_attribution_status": "not_evaluated",
                    "duration_attribution_status": "not_evaluated",
                    "cost_day": day_start.date().isoformat(),
                    "session_evidence_storage": "per_customer_daily_allocation_subcollection",
                    "allocation_state_collection": self._settings.openai_cost_allocations_collection,
                    "session_evidence_subcollection": "container_session_evidence",
                    "line_items": [],
                }
            adjustment_summary = {
                "status": "disabled",
                "adjusted_customers": 0,
                "charged_nanos": 0,
                "debt_added_nanos": 0,
                "debt_reduced_nanos": 0,
                "refunded_nanos": 0,
            }
            if self._settings.openai_cost_allocation_enabled:
                if allocation_source_status == "openai_project_exclusivity_unconfirmed":
                    adjustment_summary["status"] = allocation_source_status
                elif allocation_source_status == "provider_costs_missing_for_activity":
                    adjustment_summary["status"] = allocation_source_status
                elif allocation_source_status == "pending_bigquery_usage_export":
                    adjustment_summary["status"] = allocation_source_status
                elif not provider_cost_mature:
                    # Persist the current allocation preview, but do not apply
                    # wallet deltas until the provider bucket has aged through
                    # the configured reporting grace period.
                    adjustment_summary["status"] = "awaiting_provider_cost_maturity"
                elif authoritative_bigquery and bigquery_customer_rows is not None:
                    adjustment_summary = self._apply_bigquery_component_trueups(
                        day_start=day_start,
                        customer_rows=bigquery_customer_rows,
                        component_statuses=component_statuses,
                        unallocated_nanos=unallocated_nanos,
                    )
                elif authoritative_bigquery:
                    adjustment_summary["status"] = "bigquery_allocation_not_ready"
                else:
                    adjustment_summary = self._apply_verified_component_trueups(
                        day_start=day_start,
                        users=usage_by_subject,
                        allocation_evidence=allocation_evidence,
                        component_statuses=component_statuses,
                        unallocated_nanos=unallocated_nanos,
                    )
            review_queue_summary: dict[str, Any] = {"status": "disabled"}
            if self._settings.openai_cost_allocation_enabled:
                review_queue_summary = self._review_queue.sync_day(
                    project_id=project_scope,
                    daily_document_id=document_id,
                    day_start=day_start,
                    now=now,
                    source_status=allocation_source_status,
                    provider_cost_mature=provider_cost_mature,
                    local_estimate_nanos=local_nanos,
                    unallocated_cost_nanos=unallocated_nanos,
                    line_item_evidence=line_item_allocation_evidence,
                    adjustment_summary=adjustment_summary,
                )
                LOGGER.info(
                    "worker_openai_cost_review_day_status",
                    extra={
                        "payload": {
                            "event": "worker_openai_cost_review_day_status",
                            **review_queue_summary,
                        }
                    },
                )
            allocated_customer_count = (
                _as_nonnegative_int((bigquery_allocation_summary or {}).get("allocated_customer_count"))
                if authoritative_bigquery
                else len(allocations)
            )
            allocated_cost_nanos = (
                _as_nonnegative_int((bigquery_allocation_summary or {}).get("allocated_cost_nanos"))
                if authoritative_bigquery
                else sum(allocations.values())
            )
            payload = {
                "schema_version": 1,
                "document_id": document_id,
                "provider": "openai",
                "source": "organization_costs_api",
                "bucket_width": "1d",
                "bucket_start": day_start,
                "bucket_end": day_end,
                "project_scope": project_scope,
                "project_name": self._settings.openai_project_name or None,
                "project_filter_applied": True,
                "openai_project_exclusivity": {
                    "required_for_customer_allocation": self._settings.openai_cost_allocation_enabled,
                    "attested": self._settings.openai_cost_project_exclusive,
                    "status": "attested"
                    if self._settings.openai_cost_project_exclusive
                    else "not_attested",
                    "attestation_source": "deployment_configuration",
                    "limitation": "organization_costs_api_does_not_identify_middleware_vs_dashboard_or_other_application_sessions",
                },
                "currency": "USD",
                "provider_actual_cost_usd": float(total_usd),
                "agents_api_actual_cost_usd": float(agents_usd),
                "local_model_estimate_usd": float(local_usd),
                "agents_api_minus_local_model_estimate_usd": float(agents_usd - local_usd),
                "local_estimate_basis": "per_turn_token_rate_card; excludes aggregate cache-write and non-model OpenAI resources",
                "customer_attribution_status": (
                    adjustment_summary["status"]
                    if self._settings.openai_cost_allocation_enabled
                    else "aggregate_only_allocation_disabled"
                ),
                "wallet_adjustment_status": adjustment_summary["status"],
                "bigquery_shadow": bigquery_shadow,
                "bigquery_allocation": bigquery_allocation,
                "allocation_policy_version": (
                    BIGQUERY_ALLOCATION_POLICY_VERSION
                    if authoritative_bigquery and self._settings.openai_cost_allocation_enabled
                    else POLICY_VERSION
                    if self._settings.openai_cost_allocation_enabled
                    else None
                ),
                "allocation_source_status": allocation_source_status,
                "provider_cost_maturity_status": (
                    "not_applicable"
                    if not self._settings.openai_cost_allocation_enabled
                    else "mature"
                    if provider_cost_mature
                    else "awaiting_provider_cost_maturity"
                ),
                "allocated_customer_count": allocated_customer_count,
                "allocated_cost_nanos": allocated_cost_nanos,
                "unallocated_cost_nanos": unallocated_nanos,
                "allocation_fallbacks": allocation_notes,
                "line_item_allocation_evidence": line_item_allocation_evidence,
                "web_search_allocation": web_search_allocation_summary,
                "container_allocation": container_allocation_summary,
                "component_reconciliation": {
                    "policy": "independently_verified_cost_categories_bigquery"
                    if authoritative_bigquery
                    else "independently_verified_cost_categories",
                    "components": component_statuses,
                    "source_readiness": source_status,
                },
                "wallet_adjustments": adjustment_summary,
                "review_queue": review_queue_summary,
                "line_items": [
                    {
                        "project_id": row.get("project_id"),
                        "api_source": row.get("api_source"),
                        "line_item": row.get("line_item"),
                        "amount_usd": float(row["amount_usd"]),
                        "quantity": row.get("quantity"),
                        "quantity_unit": row.get("quantity_unit"),
                        "provider_quantity": row.get("provider_quantity"),
                        "provider_quantity_unit": row.get("provider_quantity_unit"),
                        "semantic_quantity_unit": row.get("semantic_quantity_unit"),
                        "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
                    }
                    for row in rows
                ],
                "reconciled_at": now,
                "reconciliation_window_days": lookback_days,
            }
            firestore.collection(self._settings.openai_costs_collection).document(document_id).set(
                payload,
                merge=True,
            )
            days_written += 1
        if self._settings.openai_cost_allocation_enabled:
            self._emit_review_queue_status(now)
        return OpenAICostReconciliationResult(
            status="completed",
            reconciled_days=days_written,
            provider_cost_usd=float(provider_totals),
            agents_api_cost_usd=float(agents_api_totals),
            local_estimate_usd=float(local_totals),
        )

    def _emit_review_queue_status(self, now: datetime) -> None:
        queue_snapshot = self._review_queue.global_status_snapshot(now=now)
        LOGGER.log(
            logging.WARNING if queue_snapshot["has_alertable_cases"] else logging.INFO,
            "worker_openai_cost_review_queue_status",
            extra={
                "payload": {
                    "event": "worker_openai_cost_review_queue_status",
                    **queue_snapshot,
                }
            },
        )

    def _apply_bigquery_component_trueups(
        self,
        *,
        day_start: datetime,
        customer_rows,
        component_statuses: dict[str, dict[str, Any]],
        unallocated_nanos: int,
    ) -> dict[str, Any]:
        """Stream BigQuery targets to durable Firestore work without a user map."""
        work_manifest = self._adjustment_work_queue.materialize_day_pages(
            project_id=self._settings.openai_project_id,
            day_start=day_start,
            customer_rows=customer_rows,
        )
        queued_by_component = work_manifest.get("queued_component_customer_counts", {})
        component_results: dict[str, dict[str, Any]] = {}
        unresolved_components: list[dict[str, Any]] = []
        held_provider_nanos = 0
        held_provisional_nanos = 0
        queued_component_count = 0
        for component, raw in component_statuses.items():
            item = dict(raw)
            status = str(item.get("status") or "unresolved")
            queued_count = int(queued_by_component.get(component, 0) or 0)
            item["queued_customer_count"] = queued_count
            if status == "verified":
                queued_component_count += 1
                item["status"] = "queued" if queued_count else "already_current"
                item["issues"] = []
            else:
                item["status"] = status
                item["issues"] = sorted(set(item.get("issues") or []))
                provider_held = _as_nonnegative_int(item.get("held_provider_cost_nanos"))
                provisional_held = _as_nonnegative_int(item.get("held_provisional_cost_nanos"))
                held_provider_nanos += provider_held
                held_provisional_nanos += provisional_held
                unresolved_components.append(
                    {
                        "component_key": component,
                        "status": status,
                        "issues": item["issues"] or ["provider_cost_component_not_verified"],
                        "allocated_cost_nanos_held": provider_held,
                        "provisional_cost_nanos_held": provisional_held,
                    }
                )
            component_results[component] = item

        has_unresolved = bool(unresolved_components or unallocated_nanos)
        if has_unresolved and queued_component_count:
            overall_status = "partially_queued_pending_review"
        elif has_unresolved:
            overall_status = "pending_category_review"
        elif work_manifest.get("queued_customer_count", 0):
            overall_status = "queued_for_sharded_adjustment"
        else:
            overall_status = "already_current"
        return {
            "status": overall_status,
            "adjusted_customers": 0,
            "queued_customers": int(work_manifest.get("queued_customer_count", 0) or 0),
            "charged_nanos": 0,
            "debt_added_nanos": 0,
            "debt_reduced_nanos": 0,
            "refunded_nanos": 0,
            "applied_component_count": 0,
            "queued_component_count": queued_component_count,
            "adjustment_work_manifest": work_manifest,
            "unresolved_component_count": len(unresolved_components),
            "unallocated_cost_nanos": unallocated_nanos,
            "allocated_cost_nanos_held": held_provider_nanos,
            "provisional_cost_nanos_held": held_provisional_nanos,
            "unresolved_components": unresolved_components,
            "components": component_results,
        }

    def _apply_verified_component_trueups(
        self,
        *,
        day_start: datetime,
        users: dict[str, dict[str, Any]],
        allocation_evidence: dict[str, list[dict[str, Any]]],
        component_statuses: dict[str, dict[str, Any]],
        unallocated_nanos: int,
    ) -> dict[str, Any]:
        actual_by_component: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        evidence_by_component: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for subject_id, evidence_rows in allocation_evidence.items():
            for evidence in evidence_rows:
                component = evidence.get("component_key")
                if not isinstance(component, str) or not component:
                    continue
                actual_by_component[component][subject_id] += _as_nonnegative_int(
                    evidence.get("allocated_cost_nanos")
                )
                evidence_by_component[component][subject_id].append(evidence)

        unresolved_components: list[dict[str, Any]] = []
        component_results: dict[str, dict[str, Any]] = {}
        pending_customer_cost_nanos = 0
        pending_customer_provisional_nanos = 0
        settlements_by_customer: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        all_components = set(component_statuses)
        for user in users.values():
            all_components.update(
                component
                for component, amount in user.get("provisional_components_nanos", {}).items()
                if amount > 0
            )

        for component in sorted(all_components):
            status_data = component_statuses.get(component, {})
            status = status_data.get("status")
            issue_reasons = list(status_data.get("issues") or [])
            is_model_component = _component_kind(component) in _MODEL_COMPONENT_KINDS
            if status != "verified":
                pending_amount = sum(actual_by_component.get(component, {}).values())
                pending_provisional = sum(
                    _provisional_component_amount(user, component)
                    for user in users.values()
                ) if is_model_component else 0
                pending_customer_cost_nanos += pending_amount
                pending_customer_provisional_nanos += pending_provisional
                unresolved_components.append(
                    {
                        "component_key": component,
                        "status": "unresolved",
                        "issues": issue_reasons or ["provider_cost_component_not_verified"],
                        "allocated_cost_nanos_held": pending_amount,
                        "provisional_cost_nanos_held": pending_provisional,
                    }
                )
                component_results[component] = {
                    "status": "unresolved",
                    "issues": issue_reasons or ["provider_cost_component_not_verified"],
                    "provider_cost_nanos": pending_amount,
                    "provisional_cost_nanos": pending_provisional,
                    "allocated_cost_nanos_held": pending_amount,
                    "provisional_cost_nanos_held": pending_provisional,
                    "queued_customer_count": 0,
                }
                continue

            component_eligible_customers = 0
            component_pending_nanos = 0
            component_pending_provisional_nanos = 0
            component_provider_total = sum(actual_by_component.get(component, {}).values())
            component_provisional_total = 0
            component_reasons: set[str] = set()
            for subject_id, user in users.items():
                provider_target = actual_by_component.get(component, {}).get(subject_id, 0)
                component_evidence = evidence_by_component.get(component, {}).get(subject_id, [])
                provisional_target = (
                    _provisional_component_amount(user, component)
                    if is_model_component
                    else 0
                )
                if provider_target == 0 and provisional_target == 0 and not component_evidence:
                    continue
                component_provisional_total += provisional_target
                reason = None
                if not user.get("wallet_adjustment_eligible", bool(user.get("owner_uid"))):
                    reason = "customer_wallet_identity_unresolved"
                elif is_model_component and not user.get("model_usage_attribution_complete", True):
                    reason = "model_usage_attribution_incomplete"
                elif is_model_component and not user.get("provisional_components_complete", True):
                    reason = "provisional_component_breakdown_incomplete"
                elif is_model_component and not user.get("settlement_ready", True):
                    reason = "customer_turn_settlement_incomplete"
                elif (
                    is_model_component
                    and provisional_target
                    and not evidence_by_component.get(component, {}).get(subject_id)
                ):
                    reason = "customer_component_weight_missing"
                if reason is not None:
                    component_reasons.add(reason)
                    component_pending_nanos += provider_target
                    component_pending_provisional_nanos += provisional_target
                    pending_customer_cost_nanos += provider_target
                    pending_customer_provisional_nanos += provisional_target
                    continue
                if not user.get("owner_uid"):
                    component_reasons.add("customer_wallet_identity_unresolved")
                    component_pending_nanos += provider_target
                    component_pending_provisional_nanos += provisional_target
                    pending_customer_cost_nanos += provider_target
                    pending_customer_provisional_nanos += provisional_target
                    continue
                settlements_by_customer[subject_id][component] = {
                    "provider_actual_cost_nanos": provider_target,
                    "provisional_assessed_cost_nanos": provisional_target,
                    "allocation_evidence": component_evidence,
                }
                component_eligible_customers += 1

            if component_reasons:
                unresolved_components.append(
                    {
                        "component_key": component,
                        "status": "partially_unresolved",
                        "issues": sorted(component_reasons),
                        "allocated_cost_nanos_held": component_pending_nanos,
                        "provisional_cost_nanos_held": component_pending_provisional_nanos,
                    }
                )
                component_results[component] = {
                    "status": "partially_unresolved",
                    "issues": sorted(component_reasons),
                    "provider_cost_nanos": component_provider_total,
                    "provisional_cost_nanos": component_provisional_total,
                    "allocated_cost_nanos_held": component_pending_nanos,
                    "provisional_cost_nanos_held": component_pending_provisional_nanos,
                    "eligible_customer_count": component_eligible_customers,
                    "queued_customer_count": 0,
                }
            else:
                component_results[component] = {
                    "status": "applied",
                    "issues": [],
                    "provider_cost_nanos": component_provider_total,
                    "provisional_cost_nanos": component_provisional_total,
                    "eligible_customer_count": component_eligible_customers,
                    "queued_customer_count": 0,
                }

        # Persist every customer's exact target and weight denominator first.
        # Separate shard workers apply bounded pages after the manifest is ready.
        work_manifest = self._adjustment_work_queue.materialize_day(
            project_id=self._settings.openai_project_id,
            day_start=day_start,
            settlements_by_customer=settlements_by_customer,
            users=users,
        )
        queued_customer_count = work_manifest["queued_customer_count"]
        queued_component_customer_counts = work_manifest.get(
            "queued_component_customer_counts", {}
        )
        applied_component_keys = {
            component
            for subject_settlements in settlements_by_customer.values()
            for component in subject_settlements
        }
        applied_component_count = len(applied_component_keys)
        for component, component_data in component_results.items():
            component_data["queued_customer_count"] = queued_component_customer_counts.get(
                component, 0
            )
            if "issues" in component_data:
                component_data["issues"] = sorted(set(component_data["issues"]))
            if component_data.get("status") == "applied":
                component_data["status"] = (
                    "queued"
                    if component_data["queued_customer_count"]
                    else "already_current"
                )
            if component in applied_component_keys and component_data.get("status") == "unresolved":
                component_data["status"] = "partially_unresolved"
        for unresolved_component in unresolved_components:
            unresolved_component["issues"] = sorted(
                set(unresolved_component.get("issues") or [])
            )

        has_unresolved = bool(unresolved_components or unallocated_nanos)
        if has_unresolved and applied_component_count:
            overall_status = "partially_queued_pending_review"
        elif has_unresolved:
            overall_status = "pending_category_review"
        elif queued_customer_count:
            overall_status = "queued_for_sharded_adjustment"
        else:
            overall_status = "applied"
        return {
            "status": overall_status,
            "adjusted_customers": 0,
            "queued_customers": queued_customer_count,
            "charged_nanos": 0,
            "debt_added_nanos": 0,
            "debt_reduced_nanos": 0,
            "refunded_nanos": 0,
            "applied_component_count": 0,
            "queued_component_count": applied_component_count,
            "adjustment_work_manifest": work_manifest,
            "unresolved_component_count": len(unresolved_components),
            "unallocated_cost_nanos": unallocated_nanos,
            "allocated_cost_nanos_held": pending_customer_cost_nanos,
            "provisional_cost_nanos_held": pending_customer_provisional_nanos,
            "unresolved_components": unresolved_components,
            "components": component_results,
        }

    def _fetch_buckets(self, client: httpx.Client, api_key: str, start: datetime, end: datetime) -> dict[int, list[dict[str, Any]]]:
        headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
        params: dict[str, Any] = {
            "start_time": int(start.timestamp()),
            "end_time": int(end.timestamp()),
            "bucket_width": "1d",
            "limit": 180,
            "group_by": ["project_id", "api_source", "line_item"],
        }
        params["project_ids"] = [self._settings.openai_project_id]
        results: dict[int, list[dict[str, Any]]] = defaultdict(list)
        while True:
            try:
                response = client.get(OPENAI_COSTS_URL, headers=headers, params=params)
            except httpx.RequestError as exc:
                raise RetryableWorkerError(f"OpenAI Costs API request failed: {type(exc).__name__}.") from exc
            if response.status_code >= 500 or response.status_code == 429:
                raise RetryableWorkerError(f"OpenAI Costs API returned retryable HTTP {response.status_code}.")
            if response.status_code != 200:
                raise RetryableWorkerError(f"OpenAI Costs API returned HTTP {response.status_code}.")
            try:
                payload = response.json()
            except ValueError as exc:
                raise RetryableWorkerError("OpenAI Costs API returned invalid JSON.") from exc
            if (
                not isinstance(payload, dict)
                or payload.get("object") != "page"
                or not isinstance(payload.get("data"), list)
                or not isinstance(payload.get("has_more"), bool)
            ):
                raise RetryableWorkerError("OpenAI Costs API response is missing its bucket data.")
            for bucket in payload["data"]:
                if not isinstance(bucket, dict) or not isinstance(bucket.get("results"), list):
                    raise RetryableWorkerError("OpenAI Costs API returned a malformed cost bucket.")
                bucket_start = _as_int(bucket.get("start_time"))
                bucket_end = _as_int(bucket.get("end_time"))
                if (
                    bucket_start is None
                    or bucket_end is None
                    or bucket_start < int(start.timestamp())
                    or bucket_start >= int(end.timestamp())
                    or bucket_end <= bucket_start
                    or bucket_end > int(end.timestamp())
                ):
                    raise RetryableWorkerError("OpenAI Costs API returned a bucket with invalid timestamps.")
                results.setdefault(bucket_start, [])
                for row in bucket["results"]:
                    normalized = _normalize_cost_row(row)
                    if normalized["project_id"] != self._settings.openai_project_id:
                        raise RetryableWorkerError(
                            "OpenAI Costs API returned a row outside the configured project filter."
                        )
                    results[bucket_start].append(normalized)
            if not payload["has_more"]:
                break
            page = payload.get("next_page")
            if not page:
                raise RetryableWorkerError("OpenAI Costs API indicated another page but omitted next_page.")
            params["page"] = str(page)
        return dict(results)

    def _billing_usage_for_day(
        self, client: Any, start: datetime, end: datetime
    ) -> tuple[dict[str, dict[str, Any]], int, str]:
        """Read one day's turn usage and assessed reservations for allocation."""
        users: dict[str, dict[str, Any]] = {}
        ledger_turn_count = 0
        ledger_turn_ids: set[str] = set()
        unattributed_turn_count = 0
        local_estimate_nanos = 0
        ledger_collection = client.collection(self._settings.billing_ledger_collection)
        for snapshot in _stream_date_range(ledger_collection, "created_at", start, end):
            ledger = snapshot.to_dict() or {}
            created_at = _as_utc_or_none(ledger.get("created_at"))
            if created_at is None or not start <= created_at < end:
                continue
            ledger_turn_count += 1
            ledger_turn_id = str(ledger.get("turn_id") or getattr(snapshot, "id", "") or "").strip()
            if ledger_turn_id:
                ledger_turn_ids.add(ledger_turn_id)
            subject_id = str(ledger.get("billing_subject_id") or "").strip()
            owner_uid = str(ledger.get("uid") or "").strip()
            estimate = _as_nonnegative_int(ledger.get("estimated_cost_usd_nanos"))
            local_estimate_nanos += estimate
            if not subject_id or not owner_uid:
                unattributed_turn_count += 1
                subject_id = "__unattributed__"
                owner_uid = ""
            customer = users.setdefault(subject_id, _new_usage_customer(owner_uid))
            if not owner_uid:
                customer["wallet_adjustment_eligible"] = False
                customer["settlement_ready"] = False
            if customer["owner_uid"] != owner_uid:
                raise RetryableWorkerError(
                    f"Multiple wallet owners map to billing subject {subject_id}."
                )
            customer["ledger_turn_count"] += 1
            session_id = str(ledger.get("session_id") or "").strip()
            if session_id:
                customer["ledger_session_ids"].add(session_id)
                session_metadata_fields = (
                    "openai_environment_type",
                    "openai_container_size",
                    "openai_session_created_at",
                    "openai_session_attribution_version",
                )
                if any(field in ledger for field in session_metadata_fields):
                    session_metadata = {
                        field: ledger.get(field) for field in session_metadata_fields
                    }
                    previous_metadata = customer["ledger_session_attribution"].get(
                        session_id
                    )
                    if previous_metadata is not None and previous_metadata != session_metadata:
                        _flag_container_session_attribution(
                            customer, "ledger_session_metadata_conflict"
                        )
                        customer["ledger_session_attribution"].pop(session_id, None)
                    elif previous_metadata is None:
                        customer["ledger_session_attribution"][session_id] = session_metadata
            else:
                _flag_container_session_attribution(customer, "turn_session_id_missing")
            usage = ledger.get("usage") if isinstance(ledger.get("usage"), dict) else {}
            token_data = ledger.get("billable_tokens")
            if not isinstance(token_data, dict):
                token_data = usage.get("billable_tokens") if isinstance(usage.get("billable_tokens"), dict) else {}
            cached = _as_nonnegative_int(token_data.get("input_cached"))
            uncached = _as_nonnegative_int(token_data.get("input_uncached"))
            cache_write = _as_nonnegative_int(token_data.get("input_cache_write"))
            output = _as_nonnegative_int(token_data.get("output_including_reasoning"))
            model = str(ledger.get("pricing_model") or usage.get("pricing_model") or "unknown").strip()
            token_fields_present = isinstance(token_data, dict) and all(
                isinstance(token_data.get(field), int)
                and not isinstance(token_data.get(field), bool)
                and token_data.get(field) >= 0
                for field in (
                    "input_uncached",
                    "input_cached",
                    "input_cache_write",
                    "output_including_reasoning",
                )
            )
            usage_complete = usage.get("estimated_cost_complete") is True
            customer["model_usage_attribution_complete"] = (
                customer["model_usage_attribution_complete"]
                and token_fields_present
                and usage_complete
            )
            model_data = customer["models"].setdefault(
                model,
                {
                    "input_uncached_tokens": 0,
                    "input_cached_tokens": 0,
                    "input_cache_write_tokens": 0,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "estimated_cost_nanos": 0,
                },
            )
            model_data["input_uncached_tokens"] += uncached
            model_data["input_cached_tokens"] += cached
            model_data["input_cache_write_tokens"] += cache_write
            model_data["input_tokens"] += uncached + cached + cache_write
            model_data["output_tokens"] += output
            model_data["estimated_cost_nanos"] += estimate
            resource_usage = usage.get("provider_resource_usage")
            if session_id:
                duration_by_session = customer.setdefault(
                    "openai_root_agent_turn_duration_by_session", {}
                )
                duration_evidence = duration_by_session.setdefault(
                    session_id,
                    {
                        "duration_ms": 0,
                        "ledger_turn_count": 0,
                        "reported_root_turn_count": 0,
                        "missing_turn_count": 0,
                        "complete": True,
                    },
                )
                duration_evidence["ledger_turn_count"] += 1
                duration_ms = (
                    _as_nonnegative_int(
                        resource_usage.get("openai_root_agent_turn_duration_ms")
                    )
                    if isinstance(resource_usage, dict)
                    else 0
                )
                root_turn_count = (
                    _as_nonnegative_int(
                        resource_usage.get("openai_root_agent_turn_count")
                    )
                    if isinstance(resource_usage, dict)
                    else 0
                )
                duration_is_complete = (
                    isinstance(resource_usage, dict)
                    and resource_usage.get(
                        "openai_root_agent_turn_duration_complete"
                    )
                    is True
                    and resource_usage.get("openai_root_agent_turn_duration_source")
                    == "openai_turn_started_at_completed_at"
                    and root_turn_count == 1
                    and duration_ms >= 1000
                )
                if duration_is_complete:
                    duration_evidence["duration_ms"] += duration_ms
                    duration_evidence["reported_root_turn_count"] += root_turn_count
                else:
                    duration_evidence["missing_turn_count"] += 1
                    duration_evidence["complete"] = False
            if isinstance(resource_usage, dict):
                customer["web_search_calls"] += _as_nonnegative_int(resource_usage.get("web_search_calls"))
                customer["provider_resource_usage_attribution_complete"] = (
                    customer["provider_resource_usage_attribution_complete"]
                    and resource_usage.get("attribution_complete") is True
                )
            else:
                customer["provider_resource_usage_attribution_complete"] = False

        if not self._settings.openai_cost_allocation_enabled:
            return users, local_estimate_nanos, "allocation_disabled"

        self._collect_hosted_container_sessions(client, start, end, users)

        reservations = client.collection(self._settings.billing_reservations_collection)
        reservation_turn_count = 0
        matched_reservation_turn_ids: set[str] = set()
        pending = False
        pending_provider_usage = False
        manual_review_provider_usage = False
        missing_assessment = False

        def _process_reservation(
            snapshot: Any,
            reservation: dict[str, Any],
            *,
            cross_day_lookup: bool = False,
        ) -> None:
            nonlocal reservation_turn_count, pending, pending_provider_usage, manual_review_provider_usage, missing_assessment
            turn_id = str(
                reservation.get("turn_id")
                or reservation.get("reservation_id")
                or getattr(snapshot, "id", "")
                or ""
            ).strip()
            if cross_day_lookup and turn_id in matched_reservation_turn_ids:
                return
            if turn_id and turn_id not in ledger_turn_ids:
                # If a turn started just before UTC midnight and finished after
                # midnight, its ledger lives in [end, ...) so Day+1 owns it.
                adjacent_ledger = (
                    ledger_collection.document(turn_id).get()
                    if hasattr(ledger_collection, "document")
                    else None
                )
                if adjacent_ledger is not None and getattr(adjacent_ledger, "exists", False):
                    adj_data = adjacent_ledger.to_dict() or {}
                    adj_created = _as_utc_or_none(adj_data.get("created_at"))
                    if adj_created is not None and adj_created >= end:
                        return
            reservation_turn_count += 1
            if turn_id:
                matched_reservation_turn_ids.add(turn_id)
            subject_id = str(reservation.get("billing_subject_id") or "").strip()
            owner_uid = str(reservation.get("owner_uid") or "").strip()
            if not subject_id or not owner_uid or subject_id not in users:
                missing_assessment = True
                if not subject_id or not owner_uid:
                    subject_id = "__unattributed__"
                    owner_uid = ""
                customer = users.setdefault(subject_id, _new_usage_customer(owner_uid))
                customer["wallet_adjustment_eligible"] = False
                customer["settlement_ready"] = False
                customer["model_usage_attribution_complete"] = False
                customer["provider_resource_usage_attribution_complete"] = False
            else:
                customer = users[subject_id]
            if owner_uid and customer["owner_uid"] and customer["owner_uid"] != owner_uid:
                raise RetryableWorkerError(
                    f"Reservation owner does not match turn ledger for billing subject {subject_id}."
                )
            customer["reservation_turn_count"] += 1
            state = str(reservation.get("status") or "")
            if state in {"reserved", "completed_pending", "batch_pending", "late_batch_pending", "late_usage_pending"}:
                pending = True
                customer["settlement_ready"] = False
            usage_status = reservation.get("usage_reconciliation_status")
            if usage_status == "pending":
                pending_provider_usage = True
                customer["model_usage_attribution_complete"] = False
                customer["settlement_ready"] = False
            elif usage_status == "manual_review":
                manual_review_provider_usage = True
                customer["model_usage_attribution_complete"] = False
                customer["settlement_ready"] = False
            assessed = reservation.get("billing_assessed_cost_nanos")
            if assessed is None and state in {
                "settled", "settled_shortfall", "late_settled", "late_settled_shortfall",
            }:
                assessed = reservation.get("estimated_cost_nanos")
            estimated = reservation.get("estimated_cost_nanos")
            assessed_for_components = (
                _as_nonnegative_int(assessed)
                if assessed is not None
                else _as_nonnegative_int(estimated)
                if estimated is not None
                else None
            )
            turn_record = _reservation_component_basis(reservation)
            if turn_record is None and assessed_for_components:
                # Older reservations predate the compact basis fields. Fetch
                # their ledger on demand instead of retaining per-turn copies
                # for every customer in the daily aggregation map.
                ledger_snapshot = (
                    ledger_collection.document(turn_id).get()
                    if turn_id and hasattr(ledger_collection, "document")
                    else None
                )
                if ledger_snapshot is not None and ledger_snapshot.exists:
                    legacy_ledger = ledger_snapshot.to_dict() or {}
                    legacy_usage = (
                        legacy_ledger.get("usage")
                        if isinstance(legacy_ledger.get("usage"), dict)
                        else {}
                    )
                    turn_record = {
                        "billing_model": legacy_ledger.get("pricing_model")
                        or legacy_usage.get("pricing_model"),
                        "usage": {
                            "estimated_cost_breakdown_usd": legacy_usage.get(
                                "estimated_cost_breakdown_usd"
                            )
                        },
                    }
            component_baseline = _assessed_turn_components(
                turn_record, assessed_for_components
            ) if assessed_for_components is not None else None
            if component_baseline is None:
                customer["provisional_components_complete"] = False
                customer["settlement_ready"] = False
                if assessed_for_components is None:
                    missing_assessment = True
            else:
                for component, amount in component_baseline.items():
                    customer["provisional_components_nanos"][component] = (
                        customer["provisional_components_nanos"].get(component, 0)
                        + amount
                    )

            if assessed is None:
                missing_assessment = True
                customer["settlement_ready"] = False
            else:
                customer["provisional_assessed_cost_nanos"] += _as_nonnegative_int(assessed)

        for snapshot in _stream_date_range(reservations, "created_at", start, end):
            reservation = snapshot.to_dict() or {}
            created_at = _as_utc_or_none(reservation.get("created_at"))
            if created_at is None or not start <= created_at < end:
                continue
            _process_reservation(snapshot, reservation)

        if hasattr(reservations, "document"):
            for turn_id in sorted(ledger_turn_ids - matched_reservation_turn_ids):
                extra_snapshot = reservations.document(turn_id).get()
                if extra_snapshot is not None and getattr(extra_snapshot, "exists", False):
                    extra_reservation = extra_snapshot.to_dict() or {}
                    if str(extra_reservation.get("turn_id") or turn_id).strip() == turn_id:
                        _process_reservation(
                            extra_snapshot, extra_reservation, cross_day_lookup=True
                        )

        for customer in users.values():
            if customer["ledger_turn_count"] != customer["reservation_turn_count"]:
                customer["settlement_ready"] = False
                customer["provisional_components_complete"] = False

        if ledger_turn_count != reservation_turn_count or unattributed_turn_count:
            return users, local_estimate_nanos, "manual_review_missing_billing_records"
        if any(
            customer["ledger_turn_count"] != customer["reservation_turn_count"]
            for customer in users.values()
        ) or missing_assessment:
            return users, local_estimate_nanos, "manual_review_missing_billing_records"
        if pending:
            return users, local_estimate_nanos, "pending_customer_settlement"
        if pending_provider_usage:
            return users, local_estimate_nanos, "pending_provider_usage"
        if manual_review_provider_usage:
            return users, local_estimate_nanos, "manual_review_provider_usage"
        return users, local_estimate_nanos, "ready"

    def _collect_hosted_container_sessions(
        self,
        client: Any,
        start: datetime,
        end: datetime,
        users: dict[str, dict[str, Any]],
    ) -> None:
        """Build auditable session weights for one UTC cost day."""
        active_day = start.astimezone(timezone.utc).date().isoformat()
        session_owners: dict[str, tuple[str, str, str, str, datetime]] = {}
        conflicting_sessions: set[str] = set()

        def register_session(
            subject_id: str,
            customer: dict[str, Any],
            session_id: str,
            environment_type: str,
            size: str,
            created_at: datetime,
            activity_basis: str,
        ) -> None:
            if session_id in conflicting_sessions:
                _flag_container_session_attribution(customer, "session_owner_conflict")
                return
            owner_uid = str(customer.get("owner_uid") or "").strip()
            current_owner = (
                subject_id,
                owner_uid,
                environment_type,
                size,
                created_at.astimezone(timezone.utc),
            )
            previous_owner = session_owners.get(session_id)
            if previous_owner is not None and previous_owner != current_owner:
                conflicting_sessions.add(session_id)
                for affected_subject in {previous_owner[0], subject_id}:
                    affected_customer = users.get(affected_subject)
                    if affected_customer is not None:
                        _flag_container_session_attribution(
                            affected_customer, "session_owner_conflict"
                        )
                        _flag_container_duration_attribution(
                            affected_customer, "session_owner_conflict"
                        )
                        for known_size, sessions in affected_customer[
                            "hosted_container_sessions_by_size"
                        ].items():
                            sessions.discard(session_id)
                            affected_customer[
                                "hosted_container_session_evidence_by_size"
                            ][known_size].pop(session_id, None)
                            affected_customer[
                                "hosted_container_duration_weights_by_size"
                            ][known_size].pop(session_id, None)
                return
            session_owners[session_id] = current_owner
            if environment_type != "openai_hosted":
                return

            customer["hosted_container_sessions_by_size"][size].add(session_id)
            evidence_by_size = customer["hosted_container_session_evidence_by_size"][size]
            evidence = evidence_by_size.get(session_id)
            duration_data = customer.get(
                "openai_root_agent_turn_duration_by_session", {}
            ).get(session_id)
            duration_complete = (
                isinstance(duration_data, dict)
                and duration_data.get("complete") is True
                and duration_data.get("ledger_turn_count", 0) > 0
                and duration_data.get("missing_turn_count", 0) == 0
                and duration_data.get("reported_root_turn_count")
                == duration_data.get("ledger_turn_count")
                and isinstance(duration_data.get("duration_ms"), int)
                and not isinstance(duration_data.get("duration_ms"), bool)
                and duration_data.get("duration_ms", 0) > 0
            )
            if duration_complete:
                duration_weight_ms = int(duration_data["duration_ms"])
                customer["hosted_container_duration_weights_by_size"][size][
                    session_id
                ] = duration_weight_ms
            else:
                duration_weight_ms = 0
                customer["hosted_container_duration_weights_by_size"][size].pop(
                    session_id, None
                )
                _flag_container_duration_attribution(
                    customer, "provider_root_turn_duration_missing_or_incomplete"
                )
            if evidence is None:
                evidence = {
                    "session_id": session_id,
                    "billing_subject_id": subject_id,
                    "owner_uid": owner_uid,
                    "environment_type": environment_type,
                    "container_size": size,
                    "session_created_at": created_at.astimezone(timezone.utc),
                    "active_day": active_day,
                    "activity_basis": [],
                    "duration_weight_ms": duration_weight_ms,
                    "duration_weight_complete": duration_complete,
                    "duration_weight_source": "openai_turn_started_at_completed_at",
                    "duration_weight_resolution_ms": 1000,
                    "ledger_turn_count": (
                        int(duration_data.get("ledger_turn_count", 0))
                        if isinstance(duration_data, dict)
                        else 0
                    ),
                    "reported_root_turn_count": (
                        int(duration_data.get("reported_root_turn_count", 0))
                        if isinstance(duration_data, dict)
                        else 0
                    ),
                    "missing_turn_count": (
                        int(duration_data.get("missing_turn_count", 0))
                        if isinstance(duration_data, dict)
                        else 0
                    ),
                }
                evidence_by_size[session_id] = evidence
            else:
                evidence.update(
                    {
                        "duration_weight_ms": duration_weight_ms,
                        "duration_weight_complete": duration_complete,
                        "duration_weight_source": "openai_turn_started_at_completed_at",
                        "duration_weight_resolution_ms": 1000,
                        "ledger_turn_count": (
                            int(duration_data.get("ledger_turn_count", 0))
                            if isinstance(duration_data, dict)
                            else 0
                        ),
                        "reported_root_turn_count": (
                            int(duration_data.get("reported_root_turn_count", 0))
                            if isinstance(duration_data, dict)
                            else 0
                        ),
                        "missing_turn_count": (
                            int(duration_data.get("missing_turn_count", 0))
                            if isinstance(duration_data, dict)
                            else 0
                        ),
                    }
                )
            evidence["activity_basis"] = sorted(
                set(evidence.get("activity_basis") or []) | {activity_basis}
            )

        for subject_id, customer in users.items():
            for session_id, metadata in customer["ledger_session_attribution"].items():
                normalized = _normalize_session_attribution(session_id, metadata)
                if normalized is None:
                    continue
                environment_type, size = normalized
                created_at = _as_utc_or_none(metadata.get("openai_session_created_at"))
                if created_at is None:
                    _flag_container_session_attribution(
                        customer, "session_creation_time_missing"
                    )
                    continue
                register_session(
                    subject_id,
                    customer,
                    session_id,
                    environment_type,
                    size,
                    created_at,
                    "turn_in_cost_day",
                )

        # Turn ledgers now carry immutable environment metadata, so a later
        # update to last_message_at cannot erase historical session activity.
        # Query mutable activity timestamps only as a compatibility fallback
        # for older ledgers without that snapshot. Session-creation records
        # remain queryable for sessions created without any turns.
        needs_legacy_activity_lookup = any(
            session_id not in session_owners
            for customer in users.values()
            for session_id in customer["ledger_session_ids"]
        )
        collection = client.collection(self._settings.threads_collection)
        fields = ["openai_session_created_at"]
        if needs_legacy_activity_lookup:
            fields.append("last_message_at")
        for field in fields:
            for snapshot in _stream_date_range(collection, field, start, end):
                thread = snapshot.to_dict() or {}
                activity_time = _as_utc_or_none(thread.get(field))
                if activity_time is None or not start <= activity_time < end:
                    continue
                session_id = str(thread.get("session_id") or "").strip()
                owner_uid = str(thread.get("uid") or "").strip()
                subject_id = str(thread.get("billing_subject_id") or owner_uid).strip()
                if not owner_uid or not subject_id:
                    sentinel = users.setdefault(
                        "__unattributed_hosted_session__", _new_usage_customer("")
                    )
                    _flag_container_session_attribution(
                        sentinel, "session_owner_missing"
                    )
                    previous_owner = session_owners.get(session_id)
                    if previous_owner is not None and previous_owner[0] in users:
                        _flag_container_session_attribution(
                            users[previous_owner[0]], "session_owner_missing"
                        )
                    continue
                customer = users.setdefault(subject_id, _new_usage_customer(owner_uid))
                if customer["owner_uid"] != owner_uid:
                    _flag_container_session_attribution(
                        customer, "session_wallet_owner_conflict"
                    )
                    continue

                normalized = _normalize_session_attribution(session_id, thread)
                if normalized is None:
                    _flag_container_session_attribution(
                        customer, "session_environment_or_size_missing"
                    )
                    previous_owner = session_owners.get(session_id)
                    if previous_owner is not None and previous_owner[0] in users:
                        _flag_container_session_attribution(
                            users[previous_owner[0]], "session_environment_or_size_missing"
                        )
                    continue
                environment_type, size = normalized
                created_at = _as_utc_or_none(thread.get("openai_session_created_at"))
                if created_at is None:
                    _flag_container_session_attribution(
                        customer, "session_creation_time_missing"
                    )
                    continue
                register_session(
                    subject_id,
                    customer,
                    session_id,
                    environment_type,
                    size,
                    created_at,
                    "session_created_in_cost_day"
                    if field == "openai_session_created_at"
                    else "thread_last_message_in_cost_day",
                )

        for subject_id, customer in users.items():
            for session_id in customer["ledger_session_ids"]:
                session_owner = session_owners.get(session_id)
                if (
                    session_owner is None
                    or session_owner[0] != subject_id
                    or session_owner[1] != customer.get("owner_uid")
                ):
                    _flag_container_session_attribution(
                        customer, "ledger_session_owner_unresolved"
                    )

    @staticmethod
    def _allocate_cost_rows(
        rows: list[dict[str, Any]], users: dict[str, dict[str, Any]]
    ) -> tuple[dict[str, int], dict[str, int], int]:
        """Compatibility wrapper returning allocation totals and fallback counts."""
        allocations, fallback_counts, unallocated, _, _, _, _, _ = (
            OpenAICostReconciliationService._allocate_cost_rows_detailed(rows, users)
        )
        return allocations, fallback_counts, unallocated

    @staticmethod
    def _allocate_cost_rows_detailed(
        rows: list[dict[str, Any]], users: dict[str, dict[str, Any]]
    ) -> tuple[
        dict[str, int],
        dict[str, int],
        int,
        dict[str, list[dict[str, Any]]],
        dict[str, Any],
        list[dict[str, Any]],
        dict[str, Any],
        dict[str, dict[str, Any]],
    ]:
        allocations: dict[str, int] = defaultdict(int)
        fallback_counts: dict[str, int] = defaultdict(int)
        allocation_evidence: dict[str, list[dict[str, Any]]] = defaultdict(list)
        line_item_allocation_evidence: list[dict[str, Any]] = []
        web_search_allocation_summary: dict[str, Any] = {}
        component_statuses: dict[str, dict[str, Any]] = {}
        unallocated_nanos = 0
        session_evidence_by_subject = {
            subject_id: {
                size: dict(evidence)
                for size, evidence in user.get(
                    "hosted_container_session_evidence_by_size", {}
                ).items()
            }
            for subject_id, user in users.items()
        }
        all_session_records = [
            record
            for sizes in session_evidence_by_subject.values()
            for records in sizes.values()
            for record in records.values()
        ]
        active_days = sorted(
            {
                str(record.get("active_day"))
                for record in all_session_records
                if record.get("active_day")
            }
        )
        attribution_issue_counts: dict[str, int] = defaultdict(int)
        incomplete_customers = 0
        incomplete_duration_customers = 0
        for user in users.values():
            if user.get("container_session_attribution_complete", True) is not True:
                incomplete_customers += 1
            for issue in user.get("container_session_attribution_issues", set()):
                attribution_issue_counts[str(issue)] += 1
            if user.get("container_duration_attribution_complete", True) is not True:
                incomplete_duration_customers += 1
            for issue in user.get("container_duration_attribution_issues", set()):
                attribution_issue_counts[str(issue)] += 1
        container_summary: dict[str, Any] = {
            "policy": "duration_weighted_provider_root_agent_turn_time_proxy",
            "basis": "sum_openai_root_agent_turn_elapsed_ms_per_active_session_by_size",
            "weight_unit": "milliseconds",
            "weight_source": "openai_turn_started_at_completed_at",
            "weight_resolution_ms": 1000,
            "weight_is_container_runtime": False,
            "active_day": active_days[0] if len(active_days) == 1 else None,
            "active_day_status": "single_day"
            if len(active_days) == 1
            else "no_session_evidence"
            if not active_days
            else "inconsistent_session_evidence",
            "session_attribution_status": "complete"
            if incomplete_customers == 0
            else "incomplete",
            "incomplete_customer_count": incomplete_customers,
            "duration_attribution_status": "complete"
            if incomplete_duration_customers == 0
            else "incomplete",
            "incomplete_duration_customer_count": incomplete_duration_customers,
            "attribution_issue_counts": dict(sorted(attribution_issue_counts.items())),
            "known_active_sessions_by_size": {
                size: sum(
                    len(sessions.get(size, {}))
                    for sessions in session_evidence_by_subject.values()
                )
                for size in ("small", "medium", "large")
            },
            "sessions_in_denominator_by_size": {},
            "duration_weight_total_ms_by_size": {},
            "customers_in_denominator_by_size": {},
            "line_items": [],
        }
        resource_usage_complete = all(
            user.get("provider_resource_usage_attribution_complete", True) is True
            for user in users.values()
        )
        model_usage_complete = all(
            user.get("model_usage_attribution_complete", True) is True
            for user in users.values()
        )

        def mark_component_issue(component: str | None, reason: str) -> None:
            if component is None:
                return
            current = component_statuses.get(component)
            if current is None or current.get("status") == "verified":
                component_statuses[component] = {
                    "status": "unresolved",
                    "issues": [reason],
                }
            elif reason not in current.setdefault("issues", []):
                current["issues"].append(reason)

        def mark_component_verified(component: str | None, line_item: str) -> None:
            if component is None:
                return
            current = component_statuses.get(component)
            if current is None:
                component_statuses[component] = {
                    "status": "verified",
                    "issues": [],
                    "line_items": [line_item],
                }
            elif current.get("status") == "verified":
                current.setdefault("line_items", []).append(line_item)
        local_web_search_calls = sum(
            item_weight(user, "web_search_calls") for user in users.values()
        )
        web_search_rows_by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            if cost_line_item_weight_kind(str(row.get("line_item") or "")) == "web_search_calls":
                web_search_rows_by_source[str(row.get("api_source") or "")].append(row)
        web_search_source_status: dict[str, str | None] = {}
        web_search_source_checks: list[dict[str, Any]] = []
        for source, source_rows in web_search_rows_by_source.items():
            quantities = [_provider_call_quantity(row) for row in source_rows]
            source_check: dict[str, Any] = {
                "api_source": source or None,
                "provider_row_count": len(source_rows),
                "provider_quantity_total": (
                    sum(quantity for quantity in quantities if quantity is not None)
                    if all(quantity is not None for quantity in quantities)
                    else None
                ),
                "provider_quantity_units": sorted(
                    {
                        str(row["provider_quantity_unit"])
                        for row in source_rows
                        if isinstance(row.get("provider_quantity_unit"), str)
                        and row["provider_quantity_unit"].strip()
                    }
                ),
            }
            if source != "agents_api":
                web_search_source_status[source] = "web_search_non_agents_api_source"
            elif not resource_usage_complete:
                web_search_source_status[source] = "web_search_usage_attribution_incomplete"
            elif any(quantity is None for quantity in quantities):
                web_search_source_status[source] = "web_search_provider_quantity_invalid"
            elif sum(quantity for quantity in quantities if quantity is not None) != local_web_search_calls:
                web_search_source_status[source] = "web_search_quantity_mismatch"
            else:
                web_search_source_status[source] = None
            source_check["status"] = web_search_source_status[source] or "matched"
            web_search_source_checks.append(source_check)

        web_search_issues = [
            reason for reason in web_search_source_status.values() if reason is not None
        ]
        if "agents_api" not in web_search_rows_by_source:
            if local_web_search_calls > 0:
                web_search_issues.append("web_search_provider_rows_missing")
            elif not resource_usage_complete:
                web_search_issues.append("web_search_usage_attribution_incomplete")
        if "agents_api" not in web_search_rows_by_source:
            missing_reason = (
                "web_search_provider_rows_missing"
                if local_web_search_calls > 0
                else "web_search_usage_attribution_incomplete"
                if not resource_usage_complete
                else None
            )
            if missing_reason is not None:
                fallback_counts[missing_reason] += 1
        web_search_allocation_summary = {
            "allocation_basis": "distinct_completed_web_search_call_items",
            "semantic_quantity_unit": "calls",
            "semantic_quantity_unit_source": "middleware_inferred_from_line_item",
            "requires_complete_local_attribution": True,
            "requires_exact_provider_quantity_total_match": True,
            "local_attribution_complete": resource_usage_complete,
            "local_completed_call_count": local_web_search_calls,
            "status": "manual_review"
            if web_search_issues
            else "matched"
            if web_search_rows_by_source
            else "no_activity",
            "issues": sorted(set(web_search_issues)),
            "source_checks": web_search_source_checks,
        }
        model_names = {
            model
            for user in users.values()
            for model in user.get("models", {})
            if model != "unknown"
        }
        for row_index, row in enumerate(rows):
            amount_nanos = usd_to_nanos(row["amount_usd"])
            line_item = str(row.get("line_item") or "")
            kind = cost_line_item_weight_kind(line_item)
            model = line_item_model(line_item, model_names)
            source = str(row.get("api_source") or "")
            container_size = (
                container_size_for_line_item(line_item)
                if kind == "hosted_container_sessions"
                else None
            )
            component = _allocation_component_key(kind, model, container_size)
            line_evidence: dict[str, Any] = {
                "row_index": row_index,
                "line_item": line_item,
                "api_source": source,
                "matched_model": model,
                "weight_kind": kind,
                "component_key": component,
                "allocation_status": "unallocated",
                "allocation_basis": None,
                "allocation_reason": None,
                "container_size": container_size,
                "customer_weight_total": 0,
                "customer_count": 0,
                "provider_amount_nanos": amount_nanos,
                "provider_quantity": row.get("provider_quantity"),
                "quantity_unit": row.get("quantity_unit"),
                "provider_quantity_unit": row.get("provider_quantity_unit"),
                "semantic_quantity_unit": row.get("semantic_quantity_unit"),
                "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
            }
            if kind == "hosted_container_sessions":
                line_evidence.update(
                    {
                        "allocation_policy": "duration_weighted_provider_root_agent_turn_time_proxy",
                        "weight_unit": "milliseconds",
                        "weight_source": "openai_turn_started_at_completed_at",
                        "weight_resolution_ms": 1000,
                        "weight_is_container_runtime": False,
                        "active_day": container_summary.get("active_day"),
                    }
                )
            container_line_evidence: dict[str, Any] | None = None
            if kind == "hosted_container_sessions":
                container_line_evidence = {
                    "line_item": line_item,
                    "container_size": container_size,
                    "provider_amount_nanos": amount_nanos,
                    "provider_quantity": row.get("provider_quantity"),
                    "provider_quantity_unit": row.get("provider_quantity_unit"),
                    "allocation_status": "manual_review",
                    "allocation_policy": "duration_weighted_provider_root_agent_turn_time_proxy",
                    "weight_unit": "milliseconds",
                    "weight_source": "openai_turn_started_at_completed_at",
                    "weight_resolution_ms": 1000,
                    "weight_is_container_runtime": False,
                    "active_day": container_summary.get("active_day"),
                    "duration_weight_total_ms": 0,
                    "customer_count": 0,
                    "session_count": 0,
                }
            if source != "agents_api":
                # Project costs without explicit Agents API attribution may
                # include activity outside this middleware. Never spread that
                # cost across middleware customers by token-share fallback.
                unallocated_nanos += amount_nanos
                fallback_counts["non_agents_api_cost_source"] += 1
                line_evidence["allocation_reason"] = "non_agents_api_cost_source"
                mark_component_issue(component, "non_agents_api_cost_source")
                line_item_allocation_evidence.append(line_evidence)
                if container_line_evidence is not None:
                    container_line_evidence["allocation_reason"] = "non_agents_api_cost_source"
                    container_summary["line_items"].append(container_line_evidence)
                continue
            if kind == "unrecognized_provider_cost":
                unallocated_nanos += amount_nanos
                fallback_counts["unrecognized_provider_cost_line_item"] += 1
                line_evidence["allocation_reason"] = "unrecognized_provider_cost_line_item"
                line_item_allocation_evidence.append(line_evidence)
                continue
            if kind in {
                "input_uncached_tokens",
                "input_cached_tokens",
                "output_tokens",
                "cache_write_proxy_tokens",
            } and model is None:
                # A model-specific provider row without a matching local model
                # must not borrow weights from customers using other models.
                unallocated_nanos += amount_nanos
                fallback_counts["provider_model_unmatched"] += 1
                line_evidence["allocation_reason"] = "provider_model_unmatched"
                mark_component_issue(component, "provider_model_unmatched")
                line_item_allocation_evidence.append(line_evidence)
                continue
            if kind in _MODEL_COMPONENT_KINDS and not model_usage_complete:
                unallocated_nanos += amount_nanos
                fallback_counts["model_usage_attribution_incomplete"] += 1
                line_evidence["allocation_reason"] = "model_usage_attribution_incomplete"
                mark_component_issue(component, "model_usage_attribution_incomplete")
                line_item_allocation_evidence.append(line_evidence)
                continue
            if kind in {"input_uncached_tokens", "input_cached_tokens", "output_tokens"}:
                provider_token_count = _provider_token_quantity(row)
                expected_token_count = sum(
                    model_item_weight(user, model, kind)
                    for user in users.values()
                )
                if provider_token_count is None:
                    reason = "provider_token_quantity_invalid"
                elif provider_token_count != expected_token_count:
                    reason = "provider_token_quantity_mismatch"
                else:
                    reason = None
                if reason is not None:
                    unallocated_nanos += amount_nanos
                    fallback_counts[reason] += 1
                    line_evidence["allocation_reason"] = reason
                    mark_component_issue(component, reason)
                    line_item_allocation_evidence.append(line_evidence)
                    continue
            if kind == "web_search_calls":
                reason = web_search_source_status.get(source, "web_search_non_agents_api_source")
                if reason is not None:
                    unallocated_nanos += amount_nanos
                    fallback_counts[reason] += 1
                    line_evidence["allocation_reason"] = reason
                    mark_component_issue(component, reason)
                    line_item_allocation_evidence.append(line_evidence)
                    continue
            elif kind == "hosted_container_sessions":
                if container_size is None:
                    unallocated_nanos += amount_nanos
                    fallback_counts["container_size_unrecognized"] += 1
                    line_evidence["allocation_reason"] = "container_size_unrecognized"
                    mark_component_issue(component, "container_size_unrecognized")
                    line_item_allocation_evidence.append(line_evidence)
                    container_line_evidence["allocation_reason"] = "container_size_unrecognized"
                    container_summary["line_items"].append(container_line_evidence)
                    continue
                if not all(
                    user.get("container_session_attribution_complete", True) is True
                    for user in users.values()
                ):
                    unallocated_nanos += amount_nanos
                    issue_counts: dict[str, int] = defaultdict(int)
                    for user in users.values():
                        if user.get("container_session_attribution_complete", True) is not True:
                            for issue in user.get("container_session_attribution_issues", set()):
                                issue_counts[str(issue)] += 1
                    reason = "container_session_attribution_incomplete"
                    fallback_counts[reason] += 1
                    line_evidence["allocation_reason"] = reason
                    line_evidence["attribution_issue_counts"] = dict(sorted(issue_counts.items()))
                    mark_component_issue(component, reason)
                    line_item_allocation_evidence.append(line_evidence)
                    container_line_evidence["allocation_reason"] = reason
                    container_line_evidence["attribution_issue_counts"] = dict(
                        sorted(issue_counts.items())
                    )
                    container_summary["line_items"].append(container_line_evidence)
                    continue
                if not all(
                    user.get("container_duration_attribution_complete", True) is True
                    for user in users.values()
                ):
                    unallocated_nanos += amount_nanos
                    issue_counts: dict[str, int] = defaultdict(int)
                    for user in users.values():
                        if user.get("container_duration_attribution_complete", True) is not True:
                            for issue in user.get("container_duration_attribution_issues", set()):
                                issue_counts[str(issue)] += 1
                    reason = "container_duration_attribution_incomplete"
                    fallback_counts[reason] += 1
                    line_evidence["allocation_reason"] = reason
                    line_evidence["attribution_issue_counts"] = dict(sorted(issue_counts.items()))
                    mark_component_issue(component, reason)
                    line_item_allocation_evidence.append(line_evidence)
                    container_line_evidence["allocation_reason"] = reason
                    container_line_evidence["attribution_issue_counts"] = dict(
                        sorted(issue_counts.items())
                    )
                    container_summary["line_items"].append(container_line_evidence)
                    continue
            weights: dict[str, int] = {}
            for subject_id, user in users.items():
                weight = (
                    item_weight(user, kind)
                    if kind == "web_search_calls"
                    else item_weight(user, kind, container_size=container_size)
                    if kind == "hosted_container_sessions"
                    else model_item_weight(user, model, kind)
                )
                if weight > 0:
                    weights[subject_id] = weight
            if not weights:
                unallocated_nanos += amount_nanos
                if kind in {
                    "input_uncached_tokens",
                    "input_cached_tokens",
                    "output_tokens",
                    "cache_write_proxy_tokens",
                    "web_search_calls",
                    "hosted_container_sessions",
                }:
                    reason = f"{kind}_missing_customer_weight"
                else:
                    reason = "unallocated_no_customer_weight"
                fallback_counts[reason] += 1
                line_evidence["allocation_reason"] = reason
                mark_component_issue(component, reason)
                line_item_allocation_evidence.append(line_evidence)
                if container_line_evidence is not None:
                    container_line_evidence["allocation_reason"] = reason
                    container_summary["line_items"].append(container_line_evidence)
                continue
            total_weight = sum(weights.values())
            session_allocations: dict[str, int] = {}
            session_records_by_subject: dict[str, list[dict[str, Any]]] = {}
            if kind == "hosted_container_sessions":
                session_records_by_subject = {
                    subject_id: sorted(
                        session_evidence_by_subject.get(subject_id, {}).get(
                            container_size, {}
                        ).values(),
                        key=lambda record: str(record.get("session_id") or ""),
                    )
                    for subject_id in weights
                }
                evidence_matches_weight = all(
                    sum(
                        int(record.get("duration_weight_ms", 0))
                        for record in session_records_by_subject[subject_id]
                    )
                    == weights[subject_id]
                    and all(
                        record.get("billing_subject_id") == subject_id
                        and record.get("owner_uid") == users[subject_id].get("owner_uid")
                        and record.get("environment_type") == "openai_hosted"
                        and record.get("container_size") == container_size
                        and record.get("active_day") == container_summary.get("active_day")
                        and record.get("duration_weight_complete") is True
                        and record.get("duration_weight_source")
                        == "openai_turn_started_at_completed_at"
                        and isinstance(record.get("duration_weight_ms"), int)
                        and not isinstance(record.get("duration_weight_ms"), bool)
                        and record.get("duration_weight_ms", 0) > 0
                        and record.get("duration_weight_resolution_ms") == 1000
                        for record in session_records_by_subject[subject_id]
                    )
                    for subject_id in weights
                )
                flat_session_records = [
                    record
                    for subject_records in session_records_by_subject.values()
                    for record in subject_records
                ]
                session_ids = [str(record.get("session_id") or "") for record in flat_session_records]
                evidence_matches_weight = evidence_matches_weight and (
                    len(session_ids) == len(set(session_ids))
                    and sum(
                        int(record.get("duration_weight_ms", 0))
                        for record in flat_session_records
                    )
                    == total_weight
                    and len(active_days) == 1
                )
                if not evidence_matches_weight:
                    unallocated_nanos += amount_nanos
                    reason = "container_duration_weight_evidence_incomplete"
                    fallback_counts[reason] += 1
                    attribution_issue_counts[reason] += 1
                    container_summary["duration_attribution_status"] = "incomplete"
                    container_summary["attribution_issue_counts"] = dict(
                        sorted(attribution_issue_counts.items())
                    )
                    line_evidence["allocation_reason"] = reason
                    mark_component_issue(component, reason)
                    line_item_allocation_evidence.append(line_evidence)
                    if container_line_evidence is not None:
                        container_line_evidence["allocation_reason"] = reason
                        container_summary["line_items"].append(container_line_evidence)
                    continue

                # Split integer nanos among distinct sessions using the sum of
                # provider root-turn elapsed-time proxies for each session.
                # This is an activity-weight proxy, not container runtime.
                per_session_costs = allocate_integer(
                    amount_nanos,
                    {
                        str(record["session_id"]): int(record["duration_weight_ms"])
                        for record in flat_session_records
                    },
                )
                session_allocations = per_session_costs
                row_allocations: dict[str, int] = defaultdict(int)
                for subject_id, subject_records in session_records_by_subject.items():
                    for record in subject_records:
                        session_id = str(record["session_id"])
                        row_allocations[subject_id] += per_session_costs[session_id]
                row_allocations = dict(row_allocations)
            else:
                row_allocations = allocate_integer(amount_nanos, weights)
            if kind == "hosted_container_sessions" and container_line_evidence is not None:
                container_line_evidence["duration_weight_total_ms"] = total_weight
                container_line_evidence["customer_count"] = len(weights)
                container_line_evidence["session_count"] = sum(
                    len(subject_records)
                    for subject_records in session_records_by_subject.values()
                )
                container_line_evidence["active_day"] = container_summary.get("active_day")
                line_evidence["duration_weight_total_ms"] = total_weight
            allocation_basis = {
                "input_uncached_tokens": "matching_model_input_uncached_token_count",
                "input_cached_tokens": "matching_model_cached_input_token_count",
                "output_tokens": "matching_model_output_token_count",
                "cache_write_proxy_tokens": "matching_model_input_token_share_proxy",
                "web_search_calls": "completed_web_search_calls",
                "hosted_container_sessions": "provider_root_agent_turn_elapsed_ms_by_session",
            }.get(kind)
            line_evidence.update(
                {
                    "allocation_status": "allocated"
                    if amount_nanos
                    else "zero_amount_after_nanos_rounding",
                    "allocation_basis": allocation_basis,
                    "customer_weight_total": total_weight,
                    "customer_count": len(weights),
                }
            )
            mark_component_verified(component, line_item)
            line_item_allocation_evidence.append(line_evidence)
            for subject_id, amount in row_allocations.items():
                if amount:
                    allocations[subject_id] += amount
                session_duration_weight_evidence = None
                if kind == "hosted_container_sessions":
                    session_duration_weight_evidence = []
                    for record in session_records_by_subject[subject_id]:
                        session_id = str(record["session_id"])
                        session_duration_weight_evidence.append(
                            {
                                **record,
                                "provider_row_index": row_index,
                                "provider_line_item": line_item,
                                "provider_amount_nanos": amount_nanos,
                                "provider_quantity": row.get("provider_quantity"),
                                "provider_quantity_unit": row.get("provider_quantity_unit"),
                                "duration_weight_total_ms": total_weight,
                                "session_allocated_cost_nanos": session_allocations[session_id],
                            }
                        )
                allocation_evidence[subject_id].append(
                    {
                        "provider_row_index": row_index,
                        "line_item": line_item,
                        "weight_kind": kind,
                        "component_key": component,
                        "allocation_basis": allocation_basis,
                        "container_size": container_size,
                        "customer_weight": weights[subject_id],
                        "customer_weight_total": total_weight,
                        "provider_amount_nanos": amount_nanos,
                        "allocated_cost_nanos": amount,
                        "provider_quantity": row.get("provider_quantity"),
                        "quantity_unit": row.get("quantity_unit"),
                        "provider_quantity_unit": row.get("provider_quantity_unit"),
                        "semantic_quantity_unit": row.get("semantic_quantity_unit"),
                        "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
                        **(
                            {
                                "session_duration_weight_evidence": session_duration_weight_evidence,
                                "duration_weight_total_ms": total_weight,
                                "weight_unit": "milliseconds",
                                "weight_source": "openai_turn_started_at_completed_at",
                                "weight_resolution_ms": 1000,
                            }
                            if session_duration_weight_evidence is not None
                            else {}
                        ),
                    }
                )
            if container_line_evidence is not None:
                container_line_evidence["allocation_status"] = "allocated"
                container_summary["sessions_in_denominator_by_size"][container_size] = max(
                    container_summary["sessions_in_denominator_by_size"].get(container_size, 0),
                    container_line_evidence["session_count"],
                )
                container_summary["duration_weight_total_ms_by_size"][container_size] = max(
                    container_summary["duration_weight_total_ms_by_size"].get(container_size, 0),
                    total_weight,
                )
                container_summary["customers_in_denominator_by_size"][container_size] = max(
                    container_summary["customers_in_denominator_by_size"].get(container_size, 0),
                    len(weights),
                )
                container_summary["line_items"].append(container_line_evidence)
        provider_components = set(component_statuses)
        for user in users.values():
            for component, amount in user.get("provisional_components_nanos", {}).items():
                if amount <= 0 or component in provider_components:
                    continue
                kind, _, model_name = component.partition("|")
                if any(
                    candidate.startswith(f"{kind}|")
                    and (candidate.endswith("|*") or model_name == "*")
                    for candidate in provider_components
                ):
                    continue
                mark_component_issue(component, "provider_cost_row_missing_for_assessed_component")
                fallback_counts["provider_cost_row_missing_for_assessed_component"] += 1
            if not model_usage_complete:
                continue
            for model_name, model_data in user.get("models", {}).items():
                for kind, field in (
                    ("input_uncached_tokens", "input_uncached_tokens"),
                    ("input_cached_tokens", "input_cached_tokens"),
                    ("output_tokens", "output_tokens"),
                ):
                    if not model_data.get(field):
                        continue
                    component = _allocation_component_key(kind, model_name)
                    if any(
                        candidate.startswith(f"{kind}|")
                        and (candidate.endswith("|*") or candidate == component)
                        for candidate in provider_components
                    ):
                        continue
                    mark_component_issue(component, "provider_cost_row_missing_for_local_activity")
                    fallback_counts["provider_cost_row_missing_for_local_activity"] += 1
            if user.get("web_search_calls", 0) and not any(
                candidate == "web_search_calls" for candidate in provider_components
            ):
                mark_component_issue("web_search_calls", "web_search_provider_rows_missing")
            for size, sessions in user.get("hosted_container_sessions_by_size", {}).items():
                if not sessions:
                    continue
                component = _allocation_component_key("hosted_container_sessions", None, size)
                if component not in provider_components:
                    mark_component_issue(component, "container_provider_cost_row_missing_for_local_activity")
        return (
            dict(allocations),
            dict(fallback_counts),
            unallocated_nanos,
            dict(allocation_evidence),
            container_summary,
            line_item_allocation_evidence,
            web_search_allocation_summary,
            component_statuses,
        )


def _normalize_cost_row(row: Any) -> dict[str, Any]:
    if not isinstance(row, dict):
        raise RetryableWorkerError("OpenAI Costs API returned a malformed cost row.")
    amount = row.get("amount")
    raw_value = amount.get("value") if isinstance(amount, dict) else None
    currency = str(amount.get("currency") or "usd").lower() if isinstance(amount, dict) else "usd"
    if currency != "usd":
        raise RetryableWorkerError(f"OpenAI Costs API returned unsupported currency {currency!r}.")
    try:
        amount_usd = Decimal(str(raw_value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise RetryableWorkerError("OpenAI Costs API returned a cost row without a valid amount.") from exc
    if not amount_usd.is_finite() or amount_usd < 0:
        raise RetryableWorkerError("OpenAI Costs API returned a non-finite or negative cost amount.")
    project_id = row.get("project_id")
    if not isinstance(project_id, str) or not project_id.strip():
        raise RetryableWorkerError("OpenAI Costs API returned a cost row without a project ID.")
    line_item = row.get("line_item")
    if line_item is not None and not isinstance(line_item, str):
        raise RetryableWorkerError("OpenAI Costs API returned a cost row with an invalid line item.")
    provider_quantity_unit = row.get("quantity_unit")
    if provider_quantity_unit is not None and not isinstance(provider_quantity_unit, str):
        raise RetryableWorkerError("OpenAI Costs API returned a cost row with an invalid quantity unit.")
    provider_quantity = row.get("quantity")
    is_web_search = cost_line_item_weight_kind(line_item) == "web_search_calls"
    # The Costs API has reported web-search line-item quantities with a
    # "tokens" unit even when the value matches local call counts. Preserve the
    # API fields verbatim and label the "calls" interpretation as middleware-inferred.
    semantic_quantity_unit = (
        "calls"
        if is_web_search
        else provider_quantity_unit
    )
    return {
        "amount_usd": amount_usd,
        "project_id": project_id,
        "api_source": row.get("api_source"),
        "line_item": line_item,
        "quantity": provider_quantity,
        "quantity_unit": provider_quantity_unit,
        "provider_quantity": provider_quantity,
        "provider_quantity_unit": provider_quantity_unit,
        "semantic_quantity_unit": semantic_quantity_unit,
        "semantic_quantity_unit_source": (
            "middleware_inferred_from_line_item" if is_web_search else "provider"
        ),
    }


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _stream_date_range(collection: Any, field: str, start: datetime, end: datetime):
    try:
        from google.cloud.firestore_v1.base_query import FieldFilter
    except (ImportError, ModuleNotFoundError):
        # Keep the query bounded even in environments using an older client.
        return collection.where(field, ">=", start).where(field, "<", end).stream()
    try:
        query = collection.where(filter=FieldFilter(field, ">=", start))
        query = query.where(filter=FieldFilter(field, "<", end))
    except TypeError:
        # Some Firestore-compatible clients only support the positional form.
        # Never fall back to collection.stream(): these collections can grow
        # without bound, and a full scan can make daily reconciliation costly.
        query = collection.where(field, ">=", start).where(field, "<", end)
    return query.stream()


def _as_utc_or_none(value: Any) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _as_nonnegative_int(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _provider_call_quantity(row: dict[str, Any]) -> int | None:
    if (
        row.get("semantic_quantity_unit") != "calls"
        or row.get("semantic_quantity_unit_source")
        != "middleware_inferred_from_line_item"
    ):
        return None
    provider_unit = row.get("provider_quantity_unit")
    if not isinstance(provider_unit, str) or provider_unit.strip().casefold() not in {
        "tokens",
        "calls",
    }:
        return None
    try:
        quantity = Decimal(str(row.get("provider_quantity")))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not quantity.is_finite() or quantity < 0:
        return None
    integral = quantity.to_integral_value()
    return int(integral) if quantity == integral else None


def _is_openai_project_id(value: str) -> bool:
    return bool(value and value.startswith("proj_") and value[5:].isalnum())


def _bigquery_allocation_report(
    summary: dict[str, Any], usage_day
) -> tuple[
    dict[str, dict[str, Any]],
    list[dict[str, Any]],
    dict[str, Any],
    dict[str, Any],
]:
    """Normalize BigQuery's compact JSON summary for Firestore audit fields."""
    def json_list(field: str) -> list[dict[str, Any]]:
        raw = summary.get(field)
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except ValueError as exc:
                raise RetryableWorkerError(
                    f"BigQuery allocation returned malformed {field}."
                ) from exc
        if not isinstance(raw, list):
            return []
        return [row for row in raw if isinstance(row, dict)]

    raw_components = json_list("component_statuses_json")
    component_statuses: dict[str, dict[str, Any]] = {}
    for row in raw_components:
        key = str(row.get("component_key") or "").strip()
        if not key:
            continue
        issues = row.get("issues")
        component_statuses[key] = {
            "status": str(row.get("status") or "unresolved"),
            "issues": sorted({str(issue) for issue in issues if issue})
            if isinstance(issues, list)
            else [],
            "provider_cost_nanos": _as_nonnegative_int(row.get("provider_cost_nanos")),
            "provisional_cost_nanos": _as_nonnegative_int(row.get("provisional_cost_nanos")),
            "allocated_cost_nanos": _as_nonnegative_int(row.get("allocated_cost_nanos")),
            "held_provider_cost_nanos": _as_nonnegative_int(row.get("held_provider_cost_nanos")),
            "allocated_provisional_nanos": _as_nonnegative_int(row.get("allocated_provisional_nanos")),
            "held_provisional_cost_nanos": _as_nonnegative_int(row.get("held_provisional_cost_nanos")),
            "eligible_customer_count": _as_nonnegative_int(row.get("eligible_customer_count")),
            "held_customer_count": _as_nonnegative_int(row.get("held_customer_count")),
        }

    raw_line_items = json_list("line_item_evidence_json")
    line_item_evidence: list[dict[str, Any]] = []
    basis_by_kind = {
        "input_uncached_tokens": "matching_model_input_uncached_token_count",
        "input_cached_tokens": "matching_model_cached_input_token_count",
        "output_tokens": "matching_model_output_token_count",
        "cache_write_proxy_tokens": "matching_model_input_token_share_proxy",
        "web_search_calls": "completed_web_search_calls",
        "hosted_container_sessions": "provider_root_agent_turn_elapsed_ms_by_session",
    }
    for row in raw_line_items:
        item = dict(row)
        item["provider_amount_nanos"] = _as_nonnegative_int(item.get("provider_amount_nanos"))
        item["allocated_cost_nanos"] = _as_nonnegative_int(item.get("allocated_cost_nanos"))
        item["customer_count"] = _as_nonnegative_int(item.get("customer_count"))
        item["allocation_basis"] = basis_by_kind.get(item.get("weight_kind"))
        if item.get("weight_kind") == "hosted_container_sessions":
            item["weight_is_container_runtime"] = False
        line_item_evidence.append(item)

    web_rows = [row for row in line_item_evidence if row.get("weight_kind") == "web_search_calls"]
    local_web_calls = _as_nonnegative_int(summary.get("local_web_search_calls"))
    provider_call_total = sum(
        _as_nonnegative_int(row.get("provider_call_count"))
        for row in web_rows
        if row.get("api_source") == "agents_api"
    )
    web_search_allocation = {
        "policy": "web_search_completed_call_count_v1",
        "local_completed_calls": local_web_calls,
        "provider_inferred_call_total": provider_call_total,
        "provider_reported_quantity_units": sorted(
            {str(row.get("provider_quantity_unit")) for row in web_rows if row.get("provider_quantity_unit")}
        ),
        "counts_match": bool(summary.get("web_search_counts_match")),
        "status": "verified"
        if bool(summary.get("web_search_counts_match"))
        and web_rows
        and all(
            row.get("allocation_status") == "allocated"
            and row.get("api_source") == "agents_api"
            for row in web_rows
        )
        else "not_present"
        if not web_rows and local_web_calls == 0
        else "manual_review",
        "line_items": web_rows,
    }
    container_rows = [
        row for row in line_item_evidence if row.get("weight_kind") == "hosted_container_sessions"
    ]
    hosted_sessions = _as_nonnegative_int(summary.get("hosted_session_count"))
    hosted_duration_complete = _as_nonnegative_int(
        summary.get("hosted_duration_complete_count")
    )
    container_allocation = {
        "policy": "duration_weighted_provider_root_agent_turn_time_proxy",
        "basis": "sum_openai_root_agent_turn_elapsed_ms_per_active_session_by_size",
        "weight_unit": "milliseconds",
        "weight_source": "openai_turn_started_at_completed_at",
        "weight_resolution_ms": 1000,
        "weight_is_container_runtime": False,
        "cost_day": usage_day.isoformat(),
        "hosted_session_count": hosted_sessions,
        "duration_complete_session_count": hosted_duration_complete,
        "duration_weight_total_ms": _as_nonnegative_int(
            summary.get("hosted_duration_weight_total_ms")
        ),
        "source_attribution_complete": bool(summary.get("container_source_complete", True)),
        "status": "allocated_by_duration_proxy"
        if container_rows and all(row.get("allocation_status") == "allocated" for row in container_rows)
        else "manual_review"
        if container_rows
        else "no_provider_container_cost",
        "line_items": container_rows,
    }
    return component_statuses, line_item_evidence, web_search_allocation, container_allocation


def _unallocated_cost_rows(rows: list[dict[str, Any]], reason: str) -> list[dict[str, Any]]:
    return [
        {
            "row_index": index,
            "line_item": row.get("line_item"),
            "api_source": row.get("api_source"),
            "provider_amount_nanos": usd_to_nanos(row["amount_usd"]),
            "quantity": row.get("quantity"),
            "quantity_unit": row.get("quantity_unit"),
            "provider_quantity": row.get("provider_quantity"),
            "provider_quantity_unit": row.get("provider_quantity_unit"),
            "semantic_quantity_unit": row.get("semantic_quantity_unit"),
            "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
            "allocation_status": "unallocated",
            "allocation_reason": reason,
        }
        for index, row in enumerate(rows)
    ]


def _shadow_usage_totals(users: dict[str, dict[str, Any]]) -> dict[str, int]:
    totals = {
        "customer_count": len(users),
        "turn_count": 0,
        "local_estimate_nanos": 0,
        "input_uncached_tokens": 0,
        "input_cached_tokens": 0,
        "input_cache_write_tokens": 0,
        "output_tokens": 0,
        "web_search_calls": 0,
        "session_count": 0,
    }
    for user in users.values():
        totals["turn_count"] += _as_nonnegative_int(user.get("ledger_turn_count"))
        totals["web_search_calls"] += _as_nonnegative_int(user.get("web_search_calls"))
        totals["session_count"] += len(user.get("ledger_session_ids", set()))
        for model in user.get("models", {}).values():
            if not isinstance(model, dict):
                continue
            totals["local_estimate_nanos"] += _as_nonnegative_int(model.get("estimated_cost_nanos"))
            totals["input_uncached_tokens"] += _as_nonnegative_int(model.get("input_uncached_tokens"))
            totals["input_cached_tokens"] += _as_nonnegative_int(model.get("input_cached_tokens"))
            totals["input_cache_write_tokens"] += _as_nonnegative_int(model.get("input_cache_write_tokens"))
            totals["output_tokens"] += _as_nonnegative_int(model.get("output_tokens"))
    return totals


def _shadow_totals_match(local: dict[str, int], bigquery: dict[str, Any]) -> bool:
    fields = (
        "customer_count",
        "turn_count",
        "local_estimate_nanos",
        "input_uncached_tokens",
        "input_cached_tokens",
        "input_cache_write_tokens",
        "output_tokens",
        "web_search_calls",
        "session_count",
    )
    return all(
        isinstance(bigquery.get(field), int)
        and not isinstance(bigquery.get(field), bool)
        and int(bigquery[field]) == local[field]
        for field in fields
    )


def _new_usage_customer(owner_uid: str) -> dict[str, Any]:
    return {
        "owner_uid": owner_uid,
        "wallet_adjustment_eligible": bool(owner_uid),
        "settlement_ready": True,
        "model_usage_attribution_complete": True,
        "provisional_components_complete": True,
        "models": {},
        "provisional_components_nanos": {},
        "web_search_calls": 0,
        "provider_resource_usage_attribution_complete": True,
        "container_session_attribution_complete": True,
        "container_session_attribution_issues": set(),
        "container_duration_attribution_complete": True,
        "container_duration_attribution_issues": set(),
        "openai_root_agent_turn_duration_by_session": {},
        "hosted_container_duration_weights_by_size": {
            "small": {},
            "medium": {},
            "large": {},
        },
        "hosted_container_sessions_by_size": {
            "small": set(),
            "medium": set(),
            "large": set(),
        },
        "hosted_container_session_evidence_by_size": {
            "small": {},
            "medium": {},
            "large": {},
        },
        "ledger_session_ids": set(),
        "ledger_session_attribution": {},
        "ledger_turn_count": 0,
        "reservation_turn_count": 0,
        "provisional_assessed_cost_nanos": 0,
    }


def _flag_container_session_attribution(user: dict[str, Any], reason: str) -> None:
    user["container_session_attribution_complete"] = False
    issues = user.setdefault("container_session_attribution_issues", set())
    if isinstance(issues, set):
        issues.add(reason)


def _flag_container_duration_attribution(user: dict[str, Any], reason: str) -> None:
    user["container_duration_attribution_complete"] = False
    issues = user.setdefault("container_duration_attribution_issues", set())
    if isinstance(issues, set):
        issues.add(reason)


_MODEL_COMPONENT_KINDS = {
    "input_uncached_tokens",
    "input_cached_tokens",
    "cache_write_proxy_tokens",
    "output_tokens",
}


def _allocation_component_key(
    kind: str, model: str | None, container_size: str | None = None
) -> str | None:
    if kind in _MODEL_COMPONENT_KINDS:
        return f"{kind}|{model or '*'}"
    if kind == "web_search_calls":
        return kind
    if kind == "hosted_container_sessions":
        return f"{kind}|{container_size or 'unknown'}"
    return None


def _component_kind(component: str) -> str:
    return component.split("|", 1)[0]


def _provider_token_quantity(row: dict[str, Any]) -> int | None:
    unit = row.get("provider_quantity_unit")
    if not isinstance(unit, str):
        return None
    normalized_unit = unit.strip().casefold()
    multiplier = {"tokens": 1, "1000_tokens": 1000}.get(normalized_unit)
    if multiplier is None:
        return None
    try:
        quantity = Decimal(str(row.get("provider_quantity"))) * multiplier
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not quantity.is_finite() or quantity < 0:
        return None
    integral = quantity.to_integral_value()
    return int(integral) if quantity == integral else None


def _provisional_component_amount(user: dict[str, Any], component: str) -> int:
    components = user.get("provisional_components_nanos")
    if not isinstance(components, dict):
        return 0
    if component.endswith("|*"):
        kind = _component_kind(component)
        return sum(
            _as_nonnegative_int(value)
            for key, value in components.items()
            if _component_kind(str(key)) == kind
        )
    return _as_nonnegative_int(components.get(component))


def _assessed_turn_components(
    turn_record: dict[str, Any] | None, assessed_nanos: int
) -> dict[str, int] | None:
    if turn_record is None:
        return {} if assessed_nanos == 0 else None
    usage = turn_record.get("usage")
    breakdown = usage.get("estimated_cost_breakdown_usd") if isinstance(usage, dict) else None
    model = str(
        turn_record.get("billing_model")
        or turn_record.get("model")
        or "unknown"
    ).strip()
    if not isinstance(breakdown, dict) or not model or model == "unknown":
        return {} if assessed_nanos == 0 else None
    source_categories = {
        "input_uncached_tokens": "input_uncached",
        "input_cached_tokens": "input_cached",
        "cache_write_proxy_tokens": "input_cache_write",
        "output_tokens": "output_including_reasoning",
    }
    raw_nanos: dict[str, int] = {}
    for kind, field in source_categories.items():
        value = breakdown.get(field)
        if isinstance(value, bool) or value is None:
            return {} if assessed_nanos == 0 else None
        try:
            raw_nanos[kind] = usd_to_nanos(value)
        except ValueError:
            return None
    if not any(raw_nanos.values()):
        return {} if assessed_nanos == 0 else None
    allocated = allocate_integer(assessed_nanos, raw_nanos)
    return {
        f"{kind}|{model}": amount
        for kind, amount in allocated.items()
    }


def _reservation_component_basis(
    reservation: dict[str, Any],
) -> dict[str, Any] | None:
    model = str(reservation.get("billing_model") or "").strip()
    breakdown = reservation.get("billing_estimated_cost_breakdown_usd")
    if not model and not isinstance(breakdown, dict):
        return None
    return {
        "billing_model": model or None,
        "usage": {
            "estimated_cost_breakdown_usd": breakdown
            if isinstance(breakdown, dict)
            else None
        },
    }


def _normalize_session_attribution(
    session_id: str, value: Any
) -> tuple[str, str] | None:
    if not isinstance(value, dict) or not session_id:
        return None
    version = value.get("openai_session_attribution_version")
    if type(version) is not int or version != 1:
        return None
    if _as_utc_or_none(value.get("openai_session_created_at")) is None:
        return None
    environment_type = str(value.get("openai_environment_type") or "").strip()
    if environment_type == "none":
        return environment_type, "none"
    if environment_type != "openai_hosted":
        return None
    size = str(value.get("openai_container_size") or "").strip().lower()
    if size not in {"small", "medium", "large"}:
        return None
    return environment_type, size
