"""Recover accepted OpenAI turns from saved session turns and items."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import logging
import os
from typing import Any
from urllib.parse import quote

import httpx

from common.openai_usage_metadata import has_complete_turn_token_counts
from common.schemas import TurnCompletedEvent

LOGGER = logging.getLogger(__name__)
OPENAI_API_BASE = "https://api.openai.com/v1"
OPENAI_BETA_HEADER = "agents=v1"
PAGE_SIZE = 100
MAX_ROOT_TURN_PAGES = 20
MAX_SUBAGENT_PAGES = 3
MAX_SUBAGENTS = 50
TERMINAL_STATUSES = {"completed", "failed", "cancelled"}


@dataclass(frozen=True)
class TurnIntentRecoveryResult:
    event: TurnCompletedEvent | None
    provider_turn_id: str | None
    reason: str
    provider_terminal_confirmed: bool = False
    provider_terminal_status: str | None = None


class OpenAITurnIntentRecovery:
    """Match one local intent to a unique terminal provider turn.

    Recovery uses the provider's saved turn and item APIs. It never guesses a
    customer from a shared project bucket and never treats absent usage as zero.
    """

    def __init__(
        self,
        *,
        http_client: httpx.Client | None = None,
        timeout_seconds: float = 8.0,
    ) -> None:
        self._http_client = http_client
        self._timeout_seconds = timeout_seconds

    def recover(self, intent: dict[str, Any]) -> TurnIntentRecoveryResult:
        matched_provider_turn_id: str | None = None
        matched_terminal_status: str | None = None
        api_key = os.getenv("OPENAI_API_KEY", "").strip()
        if not api_key:
            return TurnIntentRecoveryResult(None, None, "worker_api_key_unavailable")
        try:
            session_id = _required_string(intent.get("session_id"), "session_id")
            expected_hash = _required_string(intent.get("input_sha256"), "input_sha256")
            local_turn_id = _required_string(intent.get("turn_id"), "turn_id")
            anchor = _intent_anchor(intent)
            if anchor is None:
                return TurnIntentRecoveryResult(None, None, "intent_timestamp_missing")
        except ValueError as exc:
            return TurnIntentRecoveryResult(None, None, str(exc))

        owned_client = self._http_client is None
        client = self._http_client or httpx.Client(
            timeout=httpx.Timeout(self._timeout_seconds, connect=2.0)
        )
        headers = {
            "Authorization": f"Bearer {api_key}",
            "OpenAI-Beta": OPENAI_BETA_HEADER,
            "Accept": "application/json",
        }
        try:
            root_turns, root_list_complete = self._list_root_turns_in_window(
                client,
                headers,
                f"/agents/sessions/{quote(session_id, safe='')}/turns",
                anchor,
            )
            if not root_list_complete:
                return TurnIntentRecoveryResult(None, None, "root_turn_list_incomplete")

            candidates = [
                turn
                for turn in root_turns
                if not str(turn.get("subagent_id") or "").strip()
                and _in_intent_window(turn, anchor)
            ]
            matches: list[tuple[dict[str, Any], str, str]] = []
            for candidate in candidates:
                provider_turn_id = str(candidate.get("id") or candidate.get("turn_id") or "").strip()
                if not provider_turn_id:
                    continue
                items, items_complete = self._list_items(
                    client,
                    headers,
                    f"/agents/sessions/{quote(session_id, safe='')}/turns/{quote(provider_turn_id, safe='')}/items",
                )
                if not items_complete:
                    continue
                user_message = _matching_user_message(items, expected_hash)
                if user_message is None:
                    continue
                assistant_message = _joined_role_text(items, "assistant", output_only=True)
                matches.append((candidate, user_message, assistant_message))

            if len(matches) != 1:
                return TurnIntentRecoveryResult(
                    None,
                    None,
                    "provider_turn_match_missing" if not matches else "provider_turn_match_ambiguous",
                )

            root_turn, user_message, assistant_message = matches[0]
            provider_turn_id = str(root_turn.get("id") or root_turn.get("turn_id") or "").strip()
            root_turn = self._retrieve_turn(
                client,
                headers,
                f"/agents/sessions/{quote(session_id, safe='')}/turns/{quote(provider_turn_id, safe='')}",
                fallback=root_turn,
            )
            root_status = str(root_turn.get("status") or "").casefold()
            matched_provider_turn_id = provider_turn_id
            if root_status in TERMINAL_STATUSES:
                matched_terminal_status = f"agent.session.turn.{root_status}"
            if root_status not in TERMINAL_STATUSES:
                return TurnIntentRecoveryResult(None, provider_turn_id, "provider_turn_not_terminal")

            provider_started_at = _timestamp(root_turn.get("started_at"))
            completed_at = _timestamp(root_turn.get("completed_at"))
            start_at = provider_started_at or _timestamp(root_turn.get("created_at"))
            if start_at is None or completed_at is None:
                return TurnIntentRecoveryResult(
                    None,
                    provider_turn_id,
                    "provider_turn_time_missing",
                    True,
                    matched_terminal_status,
                )

            root_duration_ms = (
                max(1000, int((completed_at - provider_started_at).total_seconds() * 1000))
                if provider_started_at is not None and completed_at >= provider_started_at
                else 0
            )
            reports = [
                {
                    "turn_id": provider_turn_id,
                    "subagent_id": None,
                    "usage": root_turn.get("usage") if isinstance(root_turn.get("usage"), dict) else None,
                    "openai_turn_started_at_unix_s": (
                        int(provider_started_at.timestamp())
                        if provider_started_at is not None
                        else None
                    ),
                    "openai_turn_completed_at_unix_s": int(completed_at.timestamp()),
                    "openai_root_agent_turn_duration_ms": root_duration_ms or None,
                }
            ]
            child_turns, children_complete = self._list_subagent_turns(
                client,
                headers,
                session_id,
                start_at,
                completed_at,
            )
            if not children_complete:
                return TurnIntentRecoveryResult(
                    None,
                    provider_turn_id,
                    "subagent_turn_list_incomplete",
                    True,
                    matched_terminal_status,
                )
            for subagent_id, turn in child_turns:
                turn_id = str(turn.get("id") or turn.get("turn_id") or "").strip()
                if not turn_id:
                    return TurnIntentRecoveryResult(
                        None,
                        provider_turn_id,
                        "subagent_turn_id_missing",
                        True,
                        matched_terminal_status,
                    )
                child_completed_at = _timestamp(turn.get("completed_at"))
                if child_completed_at is None or child_completed_at > completed_at:
                    return TurnIntentRecoveryResult(
                        None,
                        provider_turn_id,
                        "subagent_turn_completion_outside_root_turn",
                        True,
                        matched_terminal_status,
                    )
                turn = self._retrieve_turn(
                    client,
                    headers,
                    f"/agents/sessions/{quote(session_id, safe='')}/subagents/{quote(subagent_id, safe='')}/turns/{quote(turn_id, safe='')}",
                    fallback=turn,
                )
                if str(turn.get("status") or "").casefold() not in TERMINAL_STATUSES:
                    return TurnIntentRecoveryResult(
                        None,
                        provider_turn_id,
                        "subagent_turn_not_terminal",
                        True,
                        matched_terminal_status,
                    )
                reports.append(
                    {
                        "turn_id": turn_id,
                        "subagent_id": subagent_id,
                        "usage": turn.get("usage") if isinstance(turn.get("usage"), dict) else None,
                    }
                )

            missing_usage = sum(
                not has_complete_turn_token_counts(report.get("usage"))
                for report in reports
            )
            intent_metadata: dict[str, Any] = {
                "request_id": intent.get("request_id"),
                "recovered_from_session": True,
            }
            if intent.get("billing_enabled", True) is True:
                intent_metadata["billing"] = {
                    "reservation_id": local_turn_id,
                    "billing_subject_id": _required_string(
                        intent.get("billing_subject_id"), "billing_subject_id"
                    ),
                    "request_id": intent.get("request_id"),
                    "agent_id": _required_string(intent.get("agent_id"), "agent_id"),
                    "reserved_amount_nanos": 0,
                    "minimum_balance_nanos": _nonnegative_int(
                        intent.get("minimum_balance_nanos")
                    ),
                    "billing_currency": str(intent.get("currency") or "USD"),
                }
            event = TurnCompletedEvent(
                event_id=f"recovered-{local_turn_id}",
                turn_id=local_turn_id,
                agent_id=_required_string(intent.get("agent_id"), "agent_id"),
                user_id=_required_string(intent.get("owner_uid"), "owner_uid"),
                thread_id=_required_string(intent.get("thread_id"), "thread_id"),
                session_id=session_id,
                user_message=user_message,
                assistant_message=assistant_message,
                created_at=_intent_anchor_datetime(intent),
                usage={
                    "provider": "openai_agents_api",
                    "billing_status": "pending_worker_processing",
                    "cost_estimation_method": "reported_agents_api_turn_tokens",
                    "pricing_model": str(intent.get("pricing_model") or ""),
                    "pricing_version": str(intent.get("pricing_version") or "") or None,
                    "pricing_snapshot": (
                        intent.get("pricing_snapshot")
                        if isinstance(intent.get("pricing_snapshot"), dict)
                        else None
                    ),
                    "raw_turn_usage_reports": reports,
                    "completed_agent_turn_count": len(reports),
                    "missing_usage_turn_count": missing_usage,
                    "provider_terminal_confirmed": True,
                    "provider_terminal_status": f"agent.session.turn.{root_status}",
                    "provider_root_turn_id": provider_turn_id,
                    # Saved items are not a guaranteed complete tool-event log.
                    # Keep later resource-cost allocation fail-closed.
                    "provider_resource_usage": {
                        # Saved items are not a guaranteed complete tool-event
                        # log, but the terminal root turn itself exposes the
                        # same provider timestamps used by the live stream.
                        "attribution_complete": False,
                        "openai_root_agent_turn_duration_ms": root_duration_ms,
                        "openai_root_agent_turn_count": 1,
                        "openai_root_agent_turn_duration_complete": root_duration_ms > 0,
                        "openai_root_agent_turn_duration_source": "openai_turn_started_at_completed_at",
                        "openai_root_agent_turn_duration_resolution_ms": 1000,
                    },
                },
                metadata=intent_metadata,
            )
            return TurnIntentRecoveryResult(
                event,
                provider_turn_id,
                "recovered",
                True,
                matched_terminal_status,
            )
        except (httpx.RequestError, ValueError, TypeError, KeyError) as exc:
            LOGGER.info(
                "OpenAI turn-intent recovery remains pending (%s).",
                type(exc).__name__,
            )
            return TurnIntentRecoveryResult(
                None,
                matched_provider_turn_id,
                "provider_lookup_unavailable",
                matched_terminal_status is not None,
                matched_terminal_status,
            )
        finally:
            if owned_client:
                client.close()

    def _list_turns(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        path: str,
        max_pages: int,
    ) -> tuple[list[dict[str, Any]], bool]:
        data: list[dict[str, Any]] = []
        params: dict[str, Any] = {"limit": PAGE_SIZE, "order": "desc"}
        for page in range(max_pages):
            response = client.get(f"{OPENAI_API_BASE}{path}", headers=headers, params=params)
            if response.status_code != 200:
                return data, False
            payload = response.json()
            rows = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(rows, list):
                return data, False
            data.extend(row for row in rows if isinstance(row, dict))
            if not payload.get("has_more"):
                return data, True
            last_id = payload.get("last_id")
            if not last_id and rows and isinstance(rows[-1], dict):
                last_id = rows[-1].get("id")
            if not last_id:
                return data, False
            if page + 1 == max_pages:
                return data, False
            params["after"] = str(last_id)
        return data, False

    def _list_root_turns_in_window(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        path: str,
        anchor: datetime,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Read newest root turns only until the intent's time window is covered."""
        data: list[dict[str, Any]] = []
        params: dict[str, Any] = {"limit": PAGE_SIZE, "order": "desc"}
        lower_bound = anchor.timestamp() - 120
        for page in range(MAX_ROOT_TURN_PAGES):
            response = client.get(
                f"{OPENAI_API_BASE}{path}", headers=headers, params=params
            )
            if response.status_code != 200:
                return data, False
            payload = response.json()
            rows = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(rows, list):
                return data, False
            for row in rows:
                if not isinstance(row, dict):
                    continue
                created_at = _timestamp(row.get("created_at"))
                if created_at is None:
                    return data, False
                if created_at.timestamp() < lower_bound:
                    # The API orders by creation time, so older pages cannot
                    # contain a candidate for this intent.
                    return data, True
                data.append(row)
            if not payload.get("has_more"):
                return data, True
            last_id = payload.get("last_id")
            if not last_id and rows and isinstance(rows[-1], dict):
                last_id = rows[-1].get("id")
            if not last_id or page + 1 == MAX_ROOT_TURN_PAGES:
                return data, False
            params["after"] = str(last_id)
        return data, False

    def _list_subagent_turns(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        session_id: str,
        root_started_at: datetime,
        root_completed_at: datetime,
    ) -> tuple[list[tuple[str, dict[str, Any]]], bool]:
        session_path = f"/agents/sessions/{quote(session_id, safe='')}"
        subagents, complete = self._list_turns(
            client,
            headers,
            f"{session_path}/subagents",
            MAX_SUBAGENT_PAGES,
        )
        if not complete or len(subagents) > MAX_SUBAGENTS:
            return [], False
        found: list[tuple[str, dict[str, Any]]] = []
        for subagent in subagents:
            subagent_id = str(subagent.get("id") or "").strip()
            if not subagent_id:
                return found, False
            path = (
                f"{session_path}/subagents/{quote(subagent_id, safe='')}/turns"
            )
            params: dict[str, Any] = {"limit": PAGE_SIZE, "order": "desc"}
            for page in range(MAX_SUBAGENT_PAGES):
                response = client.get(
                    f"{OPENAI_API_BASE}{path}", headers=headers, params=params
                )
                if response.status_code != 200:
                    return found, False
                payload = response.json()
                rows = payload.get("data") if isinstance(payload, dict) else None
                if not isinstance(rows, list):
                    return found, False
                stop_older = False
                for turn in rows:
                    if not isinstance(turn, dict):
                        continue
                    created = _timestamp(turn.get("started_at")) or _timestamp(
                        turn.get("created_at")
                    )
                    if created is None:
                        return found, False
                    if created < root_started_at:
                        stop_older = True
                        continue
                    if created <= root_completed_at:
                        found.append((subagent_id, turn))
                if stop_older or not payload.get("has_more"):
                    break
                last_id = payload.get("last_id")
                if not last_id and rows and isinstance(rows[-1], dict):
                    last_id = rows[-1].get("id")
                if not last_id or page + 1 == MAX_SUBAGENT_PAGES:
                    return found, False
                params["after"] = str(last_id)
        return found, True

    def _list_items(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        path: str,
    ) -> tuple[list[dict[str, Any]], bool]:
        data: list[dict[str, Any]] = []
        params: dict[str, Any] = {"limit": PAGE_SIZE, "order": "asc"}
        for page in range(MAX_ROOT_TURN_PAGES):
            response = client.get(f"{OPENAI_API_BASE}{path}", headers=headers, params=params)
            if response.status_code != 200:
                return data, False
            payload = response.json()
            rows = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(rows, list):
                return data, False
            data.extend(row for row in rows if isinstance(row, dict))
            if not payload.get("has_more"):
                return data, True
            last_id = payload.get("last_id")
            if not last_id and rows and isinstance(rows[-1], dict):
                last_id = rows[-1].get("id")
            if not last_id or page + 1 == MAX_ROOT_TURN_PAGES:
                return data, False
            params["after"] = str(last_id)
        return data, False

    @staticmethod
    def _retrieve_turn(
        client: httpx.Client,
        headers: dict[str, str],
        url: str,
        *,
        fallback: dict[str, Any],
    ) -> dict[str, Any]:
        response = client.get(f"{OPENAI_API_BASE}{url}", headers=headers)
        if response.status_code != 200:
            return fallback
        payload = response.json()
        return payload if isinstance(payload, dict) else fallback


def _intent_anchor(intent: dict[str, Any]) -> datetime | None:
    return _timestamp(
        intent.get("submitted_at")
        or intent.get("submission_started_at")
        or intent.get("created_at")
    )


def _intent_anchor_datetime(intent: dict[str, Any]) -> datetime:
    value = intent.get("created_at")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    timestamp = _timestamp(value)
    return timestamp or datetime.now(timezone.utc)


def _in_intent_window(turn: dict[str, Any], anchor: datetime) -> bool:
    created = _timestamp(turn.get("created_at"))
    if created is None:
        return False
    lower = anchor.timestamp() - 120
    upper = anchor.timestamp() + 900
    return lower <= created.timestamp() <= upper


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, bool) or value is None:
        return None
    try:
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _joined_role_text(
    items: list[dict[str, Any]],
    role: str,
    *,
    output_only: bool,
) -> str:
    fragments: list[str] = []
    for item in items:
        if str(item.get("role") or "").casefold() != role:
            continue
        if output_only and item.get("phase") not in {None, "final_answer"}:
            continue
        if output_only and str(item.get("status") or "").casefold() not in {
            "",
            "completed",
        }:
            continue
        content = item.get("content")
        if isinstance(content, str):
            fragments.append(content)
        elif isinstance(content, list):
            for part in content:
                if not isinstance(part, dict):
                    continue
                if part.get("type") in {
                    "input_text",
                    "output_text",
                    "text",
                } and isinstance(part.get("text"), str):
                    fragments.append(part["text"])
    return "\n".join(value for value in fragments if value).strip()


def _matching_user_message(
    items: list[dict[str, Any]], expected_hash: str
) -> str | None:
    user_messages: list[str] = []
    for item in items:
        if str(item.get("role") or "").casefold() != "user":
            continue
        content = item.get("content")
        parts: list[str] = []
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            for part in content:
                if (
                    isinstance(part, dict)
                    and part.get("type") in {"input_text", "text"}
                    and isinstance(part.get("text"), str)
                ):
                    parts.append(part["text"])
        user_messages.append("".join(parts))
    # A session turn containing multiple user inputs may represent steering of
    # an already active turn. It cannot be safely attributed to one local turn.
    if len(user_messages) != 1:
        return None
    message = user_messages[0]
    if message.strip() and hashlib.sha256(message.encode("utf-8")).hexdigest() == expected_hash:
        return message
    return None


def _required_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"intent_{field_name}_missing")
    return value.strip()


def _nonnegative_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value
