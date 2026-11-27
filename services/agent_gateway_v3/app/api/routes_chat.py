"""Buffered chat route implementation for the agent gateway."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from datetime import datetime, timezone
import hashlib
import logging

from fastapi import APIRouter, Request

from common.diagnostics import sanitize_for_diagnostics
from common.openai_usage_metadata import pin_usage_to_pricing_snapshot
from common.schemas import ChatRequest, ChatResponse
from common.session_turn_claims import SessionTurnClaimError
from services.agent_gateway_v3.app.core.auth import authenticate_request
from services.agent_gateway_v3.app.core.config import get_settings
from services.agent_gateway_v3.app.core.errors import ApiError
from services.agent_gateway_v3.app.core.logging import log_structured
from services.agent_gateway_v3.app.services.agent_registry import get_agent_config
from services.agent_gateway_v3.app.services.chat_backend_resolver import get_chat_backend_client
from services.agent_gateway_v3.app.services.chat_session_service import get_chat_session_service
from services.agent_gateway_v3.app.services.pubsub_publisher import get_pubsub_publisher
from services.agent_gateway_v3.app.services.request_context import build_request_context
from services.agent_gateway_v3.app.services.turn_event_builder import (
    build_turn_completed_event,
)
from services.agent_gateway_v3.app.services.turn_intent_repository import (
    TurnIntentRepository,
)
from services.agent_gateway_v3.app.services.session_turn_claim_repository import (
    SessionTurnClaimRepository,
)
from services.agent_gateway_v3.app.services.wallet_reservations import (
    get_wallet_balance_gate,
)


LOGGER = logging.getLogger(__name__)
CHAT_ROUTE_DIAGNOSTICS_VERSION = "chat-route-diagnostics-v3"
router = APIRouter()


@router.post("/v1/agents/{agent_id}/chat")
async def chat(request: Request, agent_id: str, payload: ChatRequest) -> ChatResponse:
    agent_config = get_agent_config(agent_id)
    if (
        getattr(get_settings(), "billing_enforcement_enabled", False)
        and not agent_config.persistence_enabled
    ):
        raise ApiError(
            503,
            "billing_persistence_required",
            "This agent cannot be used while prepaid billing is enabled because settlement is unavailable.",
            {"agent_id": agent_config.agent_id},
        )
    user_id = await authenticate_request(request)
    request_context = build_request_context(
        agent_id=agent_config.agent_id,
        client_turn_id=payload.client_turn_id,
        user_id=user_id,
    )
    log_structured(
        LOGGER,
        logging.INFO,
        "gateway_chat_started",
        request_id=request_context.request_id,
        turn_id=request_context.turn_id,
        agent_id=agent_config.agent_id,
        user_id=user_id,
        diagnostics_version=CHAT_ROUTE_DIAGNOSTICS_VERSION,
    )
    backend_started_at = datetime.now(timezone.utc)
    wallet_balance_gate = await get_wallet_balance_gate()
    backend_client = await get_chat_backend_client(agent_config)
    session_service = await get_chat_session_service()
    if payload.thread_id:
        billing_turn_context, session_result = await asyncio.gather(
            wallet_balance_gate.authorize(
                user_id=user_id,
                agent_id=agent_config.agent_id,
                request_id=request_context.request_id,
                turn_id=request_context.turn_id,
                minimum_balance_nanos=agent_config.minimum_balance_nanos,
            ),
            session_service.resolve_existing(
                agent_config=agent_config,
                user_id=user_id,
                request=payload,
            ),
        )
    else:
        billing_turn_context = await wallet_balance_gate.authorize(
            user_id=user_id,
            agent_id=agent_config.agent_id,
            request_id=request_context.request_id,
            turn_id=request_context.turn_id,
            minimum_balance_nanos=agent_config.minimum_balance_nanos,
        )
        session_result = None
    if session_result is None:
        session_result = await session_service.create_new(
            runtime_client=backend_client,
            agent_config=agent_config,
            user_id=user_id,
            request=payload,
        )
    # Follow-ups use the model tied to this provider session, even if the
    # registry has since moved the agent to a different model.
    agent_config = agent_config.model_copy(update={"model": session_result.model})
    intent_repository = None
    if billing_turn_context and agent_config.persistence_enabled:
        intent_repository = TurnIntentRepository()

    settings = get_settings()
    claim_repository = SessionTurnClaimRepository()
    claim_lease_seconds = max(900, int(settings.upstream_total_timeout_seconds) + 120)
    try:
        claim = await claim_repository.acquire(
            thread_id=session_result.thread_id,
            session_id=session_result.session_id,
            owner_uid=user_id,
            agent_id=agent_config.agent_id,
            turn_id=request_context.turn_id,
            request_id=request_context.request_id,
            input_sha256=hashlib.sha256(payload.message.encode("utf-8")).hexdigest(),
            billing_enabled=bool(intent_repository),
            persistence_enabled=agent_config.persistence_enabled,
            model=agent_config.model or "",
            pricing_version=session_result.pricing_version,
            pricing_snapshot=session_result.pricing_snapshot,
            minimum_balance_nanos=(
                billing_turn_context.minimum_balance_nanos
                if billing_turn_context
                else agent_config.minimum_balance_nanos
            ),
            lease_seconds=claim_lease_seconds,
            intent_retention_seconds=getattr(
                settings, "billing_usage_reconciliation_retention_seconds", 604800
            ),
            intent_recovery_start_seconds=int(settings.upstream_total_timeout_seconds) + 30,
            create_intent=bool(intent_repository),
        )
    except SessionTurnClaimError as exc:
        if exc.code == "turn_intent_identity_mismatch":
            raise ApiError(
                409,
                "turn_idempotency_conflict",
                "This turn ID was already used for a different user, session, or message.",
                exc.details,
            ) from exc
        raise ApiError(409, exc.code, str(exc), exc.details) from exc

    if intent_repository is not None and not claim.get("intent_created"):
        try:
            await intent_repository.create(
                turn_id=request_context.turn_id,
                idempotency_key=request_context.turn_id,
                user_id=user_id,
                agent_id=agent_config.agent_id,
                model=agent_config.model or "",
                pricing_version=session_result.pricing_version,
                pricing_snapshot=session_result.pricing_snapshot,
                thread_id=session_result.thread_id,
                session_id=session_result.session_id,
                message=payload.message,
                request_id=request_context.request_id,
                minimum_balance_nanos=billing_turn_context.minimum_balance_nanos,
            )
        except Exception:
            try:
                await claim_repository.release_not_submitted(
                    session_id=session_result.session_id,
                    turn_id=request_context.turn_id,
                    claim_token=claim["claim_token"],
                    reason="turn_intent_write_failed_before_submission",
                )
            except Exception:
                LOGGER.exception(
                    "gateway_session_turn_claim_release_failed",
                    extra={"payload": {"turn_id": request_context.turn_id}},
                )
            raise

    provider_submission_started = False
    provider_submission_accepted = False
    provider_turn_terminal_seen = False
    submission_accepted_task: asyncio.Task[None] | None = None
    prior_provider_turn_ids = (
        {str(claim["prior_provider_turn_id"])}
        if claim.get("prior_provider_turn_id")
        and getattr(backend_client, "supports_prior_provider_turn_filter", False)
        else None
    )

    async def flush_submission_accepted() -> None:
        if submission_accepted_task is not None:
            with suppress(Exception):
                await submission_accepted_task

    async def mark_provider_submission_started() -> None:
        nonlocal provider_submission_started
        await claim_repository.mark_submission_started(
            session_id=session_result.session_id,
            turn_id=request_context.turn_id,
            claim_token=claim["claim_token"],
        )
        provider_submission_started = True

    async def mark_provider_submission_accepted() -> None:
        nonlocal provider_submission_accepted, submission_accepted_task
        provider_submission_accepted = True
        if submission_accepted_task is None:
            submission_accepted_task = asyncio.create_task(
                claim_repository.mark_submitted(
                    session_id=session_result.session_id,
                    turn_id=request_context.turn_id,
                    claim_token=claim["claim_token"],
                )
            )

    async def mark_provider_turn_terminal(provider_turn_id: str, terminal_status: str) -> None:
        nonlocal provider_turn_terminal_seen
        await flush_submission_accepted()
        try:
            associated = await claim_repository.associate_provider_turn(
                claim_id=claim["claim_id"],
                session_id=session_result.session_id,
                turn_id=request_context.turn_id,
                claim_token=claim["claim_token"],
                provider_turn_id=provider_turn_id,
                owner_uid=user_id,
                request_id=request_context.request_id,
                terminal=True,
                terminal_status=terminal_status,
            )
            provider_turn_terminal_seen = bool(associated)
        except Exception:
            LOGGER.exception(
                "gateway_provider_turn_claim_release_failed",
                extra={"payload": {"turn_id": request_context.turn_id}},
            )

    async def record_request_failure(exc: Exception) -> None:
        await flush_submission_accepted()
        if provider_turn_terminal_seen:
            return
        details = exc.details if isinstance(exc, ApiError) else {}
        upstream_status = details.get("upstream_status_code") if isinstance(details, dict) else None
        confirmed_rejection = (
            isinstance(upstream_status, int) and 400 <= upstream_status < 500
        )
        definitely_not_submitted = not provider_submission_started or (
            isinstance(exc, ApiError)
            and (
                details.get("provider_submission_started") is False
                or details.get("timeout_type") == "connect"
                or exc.code.endswith("_connect_timeout")
                or exc.code == "openai_managed_unreachable"
                or confirmed_rejection
            )
        )
        try:
            if not provider_submission_accepted and definitely_not_submitted:
                await claim_repository.release_not_submitted(
                    session_id=session_result.session_id,
                    turn_id=request_context.turn_id,
                    claim_token=claim["claim_token"],
                    reason=getattr(exc, "code", type(exc).__name__),
                )
            else:
                await claim_repository.mark_outcome_unknown(
                    session_id=session_result.session_id,
                    turn_id=request_context.turn_id,
                    claim_token=claim["claim_token"],
                    reason=getattr(exc, "code", type(exc).__name__),
                    retry_after_seconds=max(
                        1,
                        int(
                            getattr(
                                settings,
                                "billing_usage_reconciliation_initial_backoff_seconds",
                                300,
                            )
                        ),
                    ),
                )
        except Exception:
            LOGGER.exception(
                "gateway_session_turn_claim_update_failed",
                extra={"payload": {"turn_id": request_context.turn_id}},
            )

    try:
        chat_kwargs: dict[str, object] = {}
        if prior_provider_turn_ids is not None:
            chat_kwargs["prior_provider_turn_ids"] = prior_provider_turn_ids
        agent_response = await backend_client.chat_buffered_query(
            agent_config=agent_config,
            user_id=user_id,
            session_id=session_result.session_id,
            message=payload.message,
            idempotency_key=request_context.turn_id,
            on_submission_started=mark_provider_submission_started,
            on_submission_accepted=mark_provider_submission_accepted,
            on_provider_turn_terminal=mark_provider_turn_terminal,
            **chat_kwargs,
        )
        await flush_submission_accepted()
    except ApiError as exc:
        await record_request_failure(exc)
        backend_latency_ms = int(
            (datetime.now(timezone.utc) - backend_started_at).total_seconds() * 1000
        )
        log_structured(
            LOGGER,
            logging.WARNING,
            "gateway_backend_call_failed",
            request_id=request_context.request_id,
            turn_id=request_context.turn_id,
            agent_id=agent_config.agent_id,
            backend=agent_config.backend,
            thread_id=session_result.thread_id,
            session_id=session_result.session_id,
            session_created=session_result.created_new,
            latency_ms=backend_latency_ms,
            diagnostics_version=CHAT_ROUTE_DIAGNOSTICS_VERSION,
            error_code=exc.code,
            error_status_code=exc.status_code,
            error_details=sanitize_for_diagnostics(exc.details),
        )
        raise
    except Exception as exc:
        await record_request_failure(exc)
        raise
    backend_latency_ms = int(
        (datetime.now(timezone.utc) - backend_started_at).total_seconds() * 1000
    )
    log_structured(
        LOGGER,
        logging.INFO,
        "gateway_backend_call_completed",
        request_id=request_context.request_id,
        turn_id=request_context.turn_id,
        agent_id=agent_config.agent_id,
        backend=agent_config.backend,
        thread_id=session_result.thread_id,
        session_id=session_result.session_id,
        session_created=session_result.created_new,
        latency_ms=backend_latency_ms,
        response_event_count=agent_response.event_count,
        reply_text_length=len(agent_response.reply_text),
        diagnostics_version=CHAT_ROUTE_DIAGNOSTICS_VERSION,
    )
    usage = pin_usage_to_pricing_snapshot(
        getattr(agent_response, "usage", {}) or {},
        model_name=session_result.model,
        pricing_version=session_result.pricing_version,
        pricing_snapshot=session_result.pricing_snapshot,
    )
    publish_result = None
    publish_latency_ms = 0
    if agent_config.persistence_enabled:
        publisher = await get_pubsub_publisher()
        persistence_event = build_turn_completed_event(
            request_context=request_context,
            agent_config=agent_config,
            user_id=user_id,
            payload=payload,
            thread_id=session_result.thread_id,
            session_id=session_result.session_id,
            assistant_message=agent_response.reply_text,
            usage=usage,
            billing_metadata=(
                billing_turn_context.event_metadata() if billing_turn_context else None
            ),
        )
        publish_started_at = datetime.now(timezone.utc)
        publish_result = await publisher.publish_turn_completed(persistence_event)
        publish_latency_ms = int(
            (datetime.now(timezone.utc) - publish_started_at).total_seconds() * 1000
        )
    latency_ms = int(
        (datetime.now(timezone.utc) - request_context.started_at).total_seconds() * 1000
    )
    log_structured(
        LOGGER,
        logging.INFO,
        "gateway_chat_completed",
        request_id=request_context.request_id,
        turn_id=request_context.turn_id,
        agent_id=agent_config.agent_id,
        thread_id=session_result.thread_id,
        session_id=session_result.session_id,
        session_created=session_result.created_new,
        backend=agent_config.backend,
        backend_latency_ms=backend_latency_ms,
        response_event_count=agent_response.event_count,
        reply_text_length=len(agent_response.reply_text),
        diagnostics_version=CHAT_ROUTE_DIAGNOSTICS_VERSION,
        pubsub_message_id=publish_result.message_id if publish_result else None,
        publish_latency_ms=publish_latency_ms,
        latency_ms=latency_ms,
    )
    return ChatResponse(
        ok=True,
        agent_id=agent_config.agent_id,
        thread_id=session_result.thread_id,
        session_id=session_result.session_id,
        turn_id=request_context.turn_id,
        reply_text=agent_response.reply_text,
        usage=usage,
    )
