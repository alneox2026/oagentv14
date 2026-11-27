"""Async gateway adapter for Firestore-backed session turn claims."""

from __future__ import annotations

import asyncio
from typing import Any, Callable

from common.session_turn_claims import FirestoreSessionTurnClaims
from services.agent_gateway_v3.app.core.config import get_settings
from services.agent_gateway_v3.app.services.firestore_client import get_firestore_client


class SessionTurnClaimRepository:
    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._claims = FirestoreSessionTurnClaims(
            claims_collection=self._settings.session_turn_claims_collection,
            threads_collection=self._settings.threads_collection,
            reservations_collection=self._settings.billing_reservations_collection,
            reconciliation_shard_count=self._settings.billing_reconciliation_shard_count,
        )

    async def acquire(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self._invoke, "acquire", **kwargs)

    async def mark_submission_started(self, **kwargs: Any) -> None:
        await asyncio.to_thread(self._invoke, "mark_submission_started", **kwargs)

    async def mark_submitted(self, **kwargs: Any) -> None:
        await asyncio.to_thread(self._invoke, "mark_submitted", **kwargs)

    async def mark_outcome_unknown(self, **kwargs: Any) -> None:
        await asyncio.to_thread(self._invoke, "mark_outcome_unknown", **kwargs)

    async def associate_provider_turn(self, **kwargs: Any) -> bool:
        return await asyncio.to_thread(self._invoke, "associate_provider_turn", **kwargs)

    async def release_not_submitted(self, **kwargs: Any) -> bool:
        return await asyncio.to_thread(self._invoke, "release_not_submitted", **kwargs)

    def _invoke(self, method_name: str, **kwargs: Any):
        client = self._firestore_client_factory()
        method = getattr(self._claims, method_name)
        return method(client, **kwargs)
