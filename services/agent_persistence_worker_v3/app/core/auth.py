"""Defense-in-depth authentication checks for Eventarc and internal worker routes."""

from __future__ import annotations

import asyncio

from fastapi import HTTPException, Request
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2 import id_token

from services.agent_persistence_worker_v3.app.core.config import get_settings


def _extract_bearer_token(authorization_header: str | None) -> str | None:
    if not authorization_header:
        return None
    scheme, _, token = authorization_header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise HTTPException(status_code=401, detail="Authorization must be a Bearer token.")
    return token.strip()


def _resolved_audience(request: Request, configured_audience: str) -> str:
    if configured_audience:
        return configured_audience
    host = str(request.headers.get("host") or "").strip()
    if host:
        return f"https://{host}"
    return ""


async def _verify_oidc_request(
    request: Request,
    *,
    allowed_emails: tuple[str, ...],
    missing_detail: str,
    invalid_detail: str,
    unexpected_account_detail: str,
) -> None:
    settings = get_settings()
    if not settings.eventarc_auth_required:
        return

    token = _extract_bearer_token(request.headers.get("Authorization"))
    if not token:
        raise HTTPException(status_code=401, detail=missing_detail)
    audience = _resolved_audience(request, settings.eventarc_audience)
    if not audience:
        raise HTTPException(status_code=500, detail="Worker OIDC audience could not be determined.")

    try:
        claims = await asyncio.to_thread(
            id_token.verify_oauth2_token,
            token,
            GoogleAuthRequest(),
            audience,
        )
    except Exception as exc:
        raise HTTPException(status_code=401, detail=invalid_detail) from exc

    allowed = {email.strip() for email in allowed_emails if email and email.strip()}
    if allowed:
        token_email = str(claims.get("email", "")).strip()
        if token_email not in allowed:
            raise HTTPException(status_code=403, detail=unexpected_account_detail)


async def verify_eventarc_request(request: Request) -> None:
    settings = get_settings()
    allowed = (
        (settings.eventarc_allowed_service_account,)
        if settings.eventarc_allowed_service_account
        else ()
    )
    await _verify_oidc_request(
        request,
        allowed_emails=allowed,
        missing_detail="Missing Eventarc bearer token.",
        invalid_detail="Invalid Eventarc bearer token.",
        unexpected_account_detail="Unexpected Eventarc service account.",
    )


async def verify_internal_request(request: Request) -> None:
    settings = get_settings()
    await _verify_oidc_request(
        request,
        allowed_emails=settings.internal_allowed_service_accounts,
        missing_detail="Missing internal service bearer token.",
        invalid_detail="Invalid internal service bearer token.",
        unexpected_account_detail="Unexpected internal caller service account.",
    )
