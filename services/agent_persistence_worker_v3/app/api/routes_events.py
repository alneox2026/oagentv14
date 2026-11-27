"""Pub/Sub event receiver for the persistence worker."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Literal

from fastapi import APIRouter, Request
from fastapi import HTTPException
from pydantic import BaseModel, Field

from common.constants import EVENT_TYPE_THREAD_DELETE_REQUESTED, EVENT_TYPE_TURN_COMPLETED
from services.agent_persistence_worker_v3.app.core.auth import (
    verify_eventarc_request,
    verify_internal_request,
)
from services.agent_persistence_worker_v3.app.core.logging import log_structured
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.models.events import (
    ThreadDeleteRequestedEvent,
    TurnCompletedEvent,
)
from services.agent_persistence_worker_v3.app.models.pubsub import PubSubPushEnvelope
from services.agent_persistence_worker_v3.app.services.delete_thread import DeleteThreadService
from services.agent_persistence_worker_v3.app.services.billing_reconciliation import (
    BillingReconciliationService,
)
from services.agent_persistence_worker_v3.app.services.persist_turn import PersistTurnService
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    OpenAICostReconciliationService,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_review_queue import (
    OpenAICostReviewQueue,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
    OpenAICostAdjustmentWorkQueue,
)
from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
    BigQueryUsageExportService,
    bigquery_mode_enabled,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings


LOGGER = logging.getLogger(__name__)
router = APIRouter()
PERSIST_SERVICE = PersistTurnService()
DELETE_THREAD_SERVICE = DeleteThreadService()
BILLING_RECONCILIATION_SERVICE = BillingReconciliationService()
OPENAI_COST_RECONCILIATION_SERVICE = OpenAICostReconciliationService()
OPENAI_COST_REVIEW_QUEUE = OpenAICostReviewQueue()
OPENAI_COST_ADJUSTMENT_WORK_QUEUE = OpenAICostAdjustmentWorkQueue()
BIGQUERY_USAGE_EXPORT_SERVICE = BigQueryUsageExportService()


class OpenAICostReviewActionRequest(BaseModel):
    action: Literal["retry", "waive"]
    request_id: str = Field(min_length=1, max_length=200)
    actor: str = Field(min_length=1, max_length=200)
    note: str = Field(min_length=1, max_length=2000)


class OpenAICostAdjustmentDrainRequest(BaseModel):
    shard_id: int = Field(ge=0)


class BillingReconciliationRequest(BaseModel):
    # Optional for compatibility with existing scheduler payloads during
    # rollout; new installations invoke one stable shard per scheduled job.
    shard_id: int | None = Field(default=None, ge=0, strict=True)


@router.post("/events/pubsub")
async def receive_pubsub_event(
    request: Request,
    envelope: PubSubPushEnvelope,
) -> dict[str, object]:
    await verify_eventarc_request(request)
    try:
        decoded_payload = envelope.message.decode_json()
        event_type = str(decoded_payload.get("event_type", "")).strip()
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid Pub/Sub event payload: {exc}",
        ) from exc

    if event_type == EVENT_TYPE_TURN_COMPLETED:
        return await _handle_turn_completed(decoded_payload)
    if event_type == EVENT_TYPE_THREAD_DELETE_REQUESTED:
        return await _handle_thread_delete_requested(decoded_payload)
    raise HTTPException(
        status_code=400,
        detail=f"Unsupported event type: {event_type or 'missing'}",
    )


@router.post("/internal/billing/reconcile")
async def reconcile_expired_billing_reservations(
    http_request: Request,
    request: BillingReconciliationRequest | None = None,
) -> dict[str, object]:
    """Cloud Scheduler / IAM-only endpoint; verifies OIDC when enabled."""

    await verify_internal_request(http_request)
    settings = get_settings()
    shard_id = request.shard_id if request is not None else None
    if shard_id is not None and shard_id >= settings.billing_reconciliation_shard_count:
        raise HTTPException(
            status_code=400,
            detail=(
                "shard_id must be less than the configured billing reconciliation "
                "shard count."
            ),
        )
    started_at = time.perf_counter()
    try:
        result = await BILLING_RECONCILIATION_SERVICE.reconcile_expired(shard_id)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_billing_reconciliation_retryable_failure",
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable billing reconciliation failure: {exc}",
        ) from exc
    export_result: dict[str, object] = {"status": "disabled"}
    if bigquery_mode_enabled(settings.openai_cost_aggregation_mode) and shard_id is not None:
        try:
            exported = await asyncio.to_thread(
                BIGQUERY_USAGE_EXPORT_SERVICE.export_shard_sync,
                shard_id,
            )
            export_result = {
                "status": exported.status,
                "scanned": exported.scanned,
                "exported": exported.exported,
                "deferred": exported.deferred,
                "failed": exported.failed,
            }
            if exported.failed:
                log_structured(
                    LOGGER,
                    logging.ERROR,
                    "worker_bigquery_usage_export_partial_failure",
                    shard_id=shard_id,
                    **export_result,
                )
        except Exception as exc:
            # Export is asynchronous for both observational and authoritative
            # BigQuery modes. Keep live billing recovery healthy while the
            # durable outbox retries independently; authoritative allocation
            # will remain gated until the day is fully exported.
            log_structured(
                LOGGER,
                logging.ERROR,
                "worker_bigquery_usage_export_failure",
                shard_id=shard_id,
                error_type=type(exc).__name__,
                reason=str(exc),
            )
            export_result = {"status": "retryable_failure"}
    duration_ms = round((time.perf_counter() - started_at) * 1000, 1)
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_billing_reconciliation_shard_status",
        scanned_reservations=result.scanned_reservations,
        settled_reservations=result.settled_reservations,
        released_reservations=result.released_reservations,
        skipped_reservations=result.skipped_reservations,
        queued_batch_entries=result.queued_batch_entries,
        settled_batches=result.settled_batches,
        settled_batch_turns=result.settled_batch_turns,
        recovered_session_claims=result.recovered_session_claims,
        shard_id=shard_id,
        duration_ms=duration_ms,
        bigquery_usage_export=export_result,
    )
    return {
        "ok": True,
        "scanned_reservations": result.scanned_reservations,
        "settled_reservations": result.settled_reservations,
        "released_reservations": result.released_reservations,
        "skipped_reservations": result.skipped_reservations,
        "queued_batch_entries": result.queued_batch_entries,
        "settled_batches": result.settled_batches,
        "settled_batch_turns": result.settled_batch_turns,
        "recovered_session_claims": result.recovered_session_claims,
        "shard_id": shard_id,
        "duration_ms": duration_ms,
        "bigquery_usage_export": export_result,
    }


@router.post("/internal/billing/reconcile-openai-costs")
async def reconcile_openai_provider_costs(http_request: Request) -> dict[str, object]:
    """Daily Cloud Scheduler endpoint; verifies OIDC when enabled."""
    await verify_internal_request(http_request)
    try:
        result = await OPENAI_COST_RECONCILIATION_SERVICE.reconcile()
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_reconciliation_retryable_failure",
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable OpenAI cost reconciliation failure: {exc}",
        ) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_reconciliation_failed",
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="OpenAI cost reconciliation failed; Cloud Scheduler will retry.",
        ) from exc
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_openai_cost_reconciliation_completed",
        status=result.status,
        reconciled_days=result.reconciled_days,
        provider_cost_usd=result.provider_cost_usd,
        agents_api_cost_usd=result.agents_api_cost_usd,
        local_estimate_usd=result.local_estimate_usd,
    )
    return {
        "ok": result.status in {"completed", "disabled"},
        "status": result.status,
        "reconciled_days": result.reconciled_days,
        "provider_cost_usd": result.provider_cost_usd,
        "agents_api_cost_usd": result.agents_api_cost_usd,
        "local_estimate_usd": result.local_estimate_usd,
    }


@router.post("/internal/billing/openai-cost-adjustments/drain")
async def drain_openai_cost_adjustment_shard(
    http_request: Request,
    request: OpenAICostAdjustmentDrainRequest,
) -> dict[str, object]:
    """Drain one bounded, IAM-protected customer adjustment shard."""
    await verify_internal_request(http_request)
    settings = get_settings()
    if not settings.openai_cost_allocation_enabled:
        return {"ok": True, "status": "disabled", "shard_id": request.shard_id}
    try:
        result = await asyncio.to_thread(
            OPENAI_COST_ADJUSTMENT_WORK_QUEUE.drain_shard,
            shard_id=request.shard_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_adjustment_shard_failure",
            shard_id=request.shard_id,
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="OpenAI customer adjustment shard failed; the durable work items remain retryable.",
        ) from exc
    log_structured(
        LOGGER,
        logging.WARNING if result["has_pending_work"] or result["failed_count"] else logging.INFO,
        "worker_openai_cost_adjustment_shard_status",
        **result,
    )
    return {"ok": result["failed_count"] == 0, "status": "drained", **result}


@router.post("/internal/billing/openai-cost-review/{case_id}/actions")
async def record_openai_cost_review_action(
    case_id: str,
    action: OpenAICostReviewActionRequest,
    request: Request,
) -> dict[str, object]:
    """Record an operator retry or no-charge disposition under Cloud Run IAM."""
    await verify_internal_request(request)
    record_action = (
        OPENAI_COST_REVIEW_QUEUE.record_operator_retry
        if action.action == "retry"
        else OPENAI_COST_REVIEW_QUEUE.record_operator_waiver
    )
    try:
        recorded = await asyncio.to_thread(
            record_action,
            case_id=case_id,
            request_id=action.request_id,
            actor=action.actor,
            note=action.note,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_review_action_persistence_failed",
            case_id=case_id,
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="Unable to persist OpenAI cost review action; retry with the same request_id.",
        ) from exc

    log_structured(
        LOGGER,
        logging.WARNING,
        "worker_openai_cost_review_operator_action",
        case_id=case_id,
        action=action.action,
        declared_actor=action.actor,
        request_id=action.request_id,
        client_host=request.client.host if request.client else None,
        duplicate=recorded["duplicate"],
    )
    if action.action == "waive":
        case_status = await asyncio.to_thread(
            OPENAI_COST_REVIEW_QUEUE.get_case_status,
            case_id,
        )
        return {
            "ok": True,
            "status": case_status.get("status") if case_status else "missing",
            "case_id": case_id,
            "action_id": recorded["action_id"],
            "duplicate_action": recorded["duplicate"],
            "case": case_status,
            "wallet_override": False,
            "customer_wallet_adjustment": "none; provider cost remains unallocated",
        }

    try:
        result = await OPENAI_COST_RECONCILIATION_SERVICE.reconcile()
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_review_retry_failed",
            case_id=case_id,
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retry request was recorded, but reconciliation failed and will retry on schedule: {exc}",
        ) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_review_retry_failed",
            case_id=case_id,
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="OpenAI cost review retry failed; the case remains durable for the scheduled retry.",
        ) from exc
    case_status = await asyncio.to_thread(
        OPENAI_COST_REVIEW_QUEUE.get_case_status,
        case_id,
    )
    return {
        "ok": True,
        "status": result.status,
        "case_id": case_id,
        "action_id": recorded["action_id"],
        "duplicate_action": recorded["duplicate"],
        "case": case_status,
        "reconciled_days": result.reconciled_days,
        "wallet_override": False,
    }


async def _handle_turn_completed(decoded_payload: dict[str, object]) -> dict[str, object]:
    try:
        event = TurnCompletedEvent(**decoded_payload)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid turn-completed payload: {exc}",
        ) from exc
    try:
        result = await PERSIST_SERVICE.persist(event)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_event_persist_retryable_failure",
            event_id=event.event_id,
            thread_id=event.thread_id,
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable persistence failure: {exc}",
        ) from exc

    if result.ignored_reason:
        event_name = (
            "worker_event_integrity_rejected"
            if result.ignored_reason
            in {"uid_mismatch", "agent_id_mismatch", "session_id_mismatch"}
            else "worker_event_ignored"
        )
        log_level = logging.ERROR if event_name == "worker_event_integrity_rejected" else logging.WARNING
        log_structured(
            LOGGER,
            log_level,
            event_name,
            event_id=result.event_id,
            thread_id=result.thread_id,
            persisted=result.persisted,
            billing_settlement_status=getattr(result, "billing_settlement_status", None),
            ignored_reason=result.ignored_reason,
        )
    else:
        log_structured(
            LOGGER,
            logging.INFO,
            "worker_event_persisted",
            event_id=result.event_id,
            thread_id=result.thread_id,
            persisted=result.persisted,
            billing_settlement_status=getattr(result, "billing_settlement_status", None),
        )
    return {
        "ok": True,
        "event_id": result.event_id,
        "thread_id": result.thread_id,
        "persisted": result.persisted,
        "ignored_reason": result.ignored_reason,
        "billing_settlement_status": getattr(result, "billing_settlement_status", None),
    }


async def _handle_thread_delete_requested(
    decoded_payload: dict[str, object],
) -> dict[str, object]:
    try:
        event = ThreadDeleteRequestedEvent(**decoded_payload)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid thread-delete payload: {exc}",
        ) from exc
    try:
        result = await DELETE_THREAD_SERVICE.delete_requested(event)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_thread_delete_retryable_failure",
            event_id=event.event_id,
            thread_id=event.thread_id,
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable delete failure: {exc}",
        ) from exc

    log_structured(
        LOGGER,
        logging.INFO,
        "worker_thread_delete_processed",
        event_id=result.event_id,
        thread_id=result.thread_id,
        runtime_session_status=result.runtime_session_status,
    )
    return {
        "ok": True,
        "event_id": result.event_id,
        "thread_id": result.thread_id,
        "runtime_session_status": result.runtime_session_status,
    }
