"""Durable sharded work queue for materialized daily customer cost adjustments."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from google.cloud import firestore

from common.firestore import get_transaction_document_snapshot
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client
from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
    OpenAICostWalletAdjustmentService,
)

LOGGER = logging.getLogger(__name__)
_MAX_BATCH_WRITES = 400
_LEASE_SECONDS = 300
_RETRY_SECONDS = 300


class OpenAICostAdjustmentWorkQueue:
    """Materialize complete daily weights before applying wallet changes."""

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
        wallet_adjustment_service: OpenAICostWalletAdjustmentService | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._wallet_adjustment_service = wallet_adjustment_service or OpenAICostWalletAdjustmentService(
            firestore_client_factory=self._firestore_client_factory
        )

    def materialize_day(
        self,
        *,
        project_id: str,
        day_start: datetime,
        settlements_by_customer: dict[str, dict[str, dict[str, Any]]],
        users: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        """Compatibility wrapper; large callers should use ``materialize_day_pages``."""
        def rows():
            for subject_id in settlements_by_customer:
                yield (
                    subject_id,
                    users[subject_id],
                    settlements_by_customer[subject_id],
                )

        return self.materialize_day_pages(
            project_id=project_id,
            day_start=day_start,
            customer_rows=rows(),
        )

    def materialize_day_pages(
        self,
        *,
        project_id: str,
        day_start: datetime,
        customer_rows: Iterable[tuple[str, dict[str, Any], dict[str, dict[str, Any]]]],
    ) -> dict[str, Any]:
        """Durably write a streamed customer set in bounded pages.

        Each row is ``(billing_subject_id, user_metadata, component_targets)``.
        The manifest remains non-ready until all work items and shared
        denominators have been written, so a partial scan can never charge.
        """
        day = _as_utc(day_start)
        client = self._firestore_client_factory()
        collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        manifest_id = _manifest_id(project_id, day)
        manifest_ref = collection.document(f"day_{manifest_id}")
        generation = uuid.uuid4().hex
        denominators: dict[str, dict[str, Any]] = {}
        # Invalidate a previous generation before replacing any of its work
        # items. A scheduled shard may be running at the same time as a cost
        # retry; it must not apply a mixture of old and new targets.
        try:
            manifest_ref.set(
                {
                    "schema_version": 1,
                    "record_type": "daily_manifest",
                    "manifest_id": manifest_id,
                    "project_id": project_id,
                    "cost_day": day.date().isoformat(),
                    "generation": generation,
                    "status": "materializing",
                    "shard_count": self._settings.openai_cost_adjustment_shard_count,
                    "materialization_started_at": datetime.now(timezone.utc),
                },
                merge=True,
            )
        except Exception as exc:
            raise RetryableWorkerError(
                "Failed to fence an earlier OpenAI allocation generation before rematerialization."
            ) from exc

        materialized_count = 0
        queued_customer_count = 0
        queued_component_customer_counts: dict[str, int] = {}
        page: list[tuple[Any, dict[str, Any], str]] = []

        def write_page(rows: list[tuple[Any, dict[str, Any], str]]) -> None:
            nonlocal queued_customer_count
            if not rows:
                return
            refs = [ref for ref, _, _ in rows]
            existing = {
                snapshot.id: snapshot.to_dict() or {}
                for snapshot in client.get_all(refs)
            }
            pending_writes: list[tuple[Any, dict[str, Any]]] = []
            for work_ref, work, work_fingerprint in rows:
                work["generation"] = generation
                prior = existing.get(work_ref.id, {})
                unchanged_and_done = (
                    prior.get("payload_fingerprint") == work_fingerprint
                    and prior.get("status") == "complete"
                )
                if unchanged_and_done:
                    # Completed identical targets need no rewrite. Their old
                    # generation is harmless because only pending work is
                    # claimed; a changed target is fenced into this generation.
                    continue
                work.update(
                    {
                        "status": "pending",
                        "attempt_count": int(prior.get("attempt_count", 0)),
                        "next_attempt_at": datetime.now(timezone.utc),
                        "created_at": prior.get("created_at") or datetime.now(timezone.utc),
                    }
                )
                pending_writes.append((work_ref, work))
                queued_customer_count += 1
                for component in work.get("component_settlements", {}):
                    queued_component_customer_counts[component] = (
                        queued_component_customer_counts.get(component, 0) + 1
                    )
            if not pending_writes:
                return
            batch = client.batch()
            for work_ref, work in pending_writes:
                batch.set(work_ref, work)
            try:
                batch.commit()
            except Exception as exc:
                raise RetryableWorkerError(
                    "Failed to persist a page of OpenAI daily customer allocation work."
                ) from exc

        # Each invocation can be fed from a bounded cursor page by an upstream
        # materializer. This method retains at most one Firestore write page.
        for subject_id, user, component_targets in customer_rows:
            subject_id = str(subject_id).strip()
            owner_uid = str(user.get("owner_uid") or "").strip()
            if not subject_id or not owner_uid:
                raise RetryableWorkerError(
                    "Daily allocation materialization received a customer without a server-owned identity."
                )
            customer_settlements = self._wallet_adjustment_service.prepare_component_settlements(
                billing_subject_id=subject_id,
                owner_uid=owner_uid,
                project_id=project_id,
                day_start=day,
                component_settlements=component_targets,
            )
            allocation_weights = _weight_manifest(customer_settlements)
            for key, row in _denominator_manifest(allocation_weights).items():
                previous = denominators.get(key)
                if previous is not None and previous != row:
                    raise RetryableWorkerError(
                        f"Daily allocation denominator disagrees across customers for {key}."
                    )
                denominators[key] = row
            work_id = _work_item_id(project_id, day, subject_id)
            work_ref = collection.document(work_id)
            work = {
                "schema_version": 1,
                "record_type": "customer_adjustment",
                "work_id": work_id,
                "manifest_id": manifest_id,
                "generation": generation,
                "project_id": project_id,
                "cost_day": day.date().isoformat(),
                "billing_subject_id": subject_id,
                "owner_uid": owner_uid,
                "component_settlements": customer_settlements,
                "allocation_weights": allocation_weights,
                "shard_id": _shard_id(subject_id, self._settings.openai_cost_adjustment_shard_count),
                "updated_at": datetime.now(timezone.utc),
            }
            # A random generation and write timestamp are fencing metadata,
            # not part of the adjustment target. Excluding them lets an
            # unchanged completed customer stay complete on later daily runs.
            fingerprint_payload = {
                key: value
                for key, value in work.items()
                if key not in {"generation", "updated_at"}
            }
            work_fingerprint = _fingerprint(fingerprint_payload)
            work["payload_fingerprint"] = work_fingerprint
            page.append((work_ref, work, work_fingerprint))
            materialized_count += 1
            if len(page) >= _MAX_BATCH_WRITES:
                write_page(page)
                page = []
        write_page(page)

        manifest = {
            "schema_version": 1,
            "record_type": "daily_manifest",
            "manifest_id": manifest_id,
            "project_id": project_id,
            "cost_day": day.date().isoformat(),
            "generation": generation,
            "status": "ready",
            "materialized_customer_count": materialized_count,
            "queued_customer_count": queued_customer_count,
            "unchanged_complete_customer_count": materialized_count - queued_customer_count,
            "queued_component_customer_counts": queued_component_customer_counts,
            "denominators": denominators,
            "shard_count": self._settings.openai_cost_adjustment_shard_count,
            "materialized_at": datetime.now(timezone.utc),
        }
        try:
            manifest_ref.set(manifest, merge=True)
        except Exception as exc:
            raise RetryableWorkerError(
                "Failed to finalize OpenAI daily allocation materialization; wallet work remains gated."
            ) from exc
        return {
            "manifest_id": manifest_id,
            "generation": generation,
            "materialized_customer_count": materialized_count,
            "queued_customer_count": queued_customer_count,
            "unchanged_complete_customer_count": materialized_count - queued_customer_count,
            "queued_component_customer_counts": queued_component_customer_counts,
            "denominator_count": len(denominators),
            "shard_count": self._settings.openai_cost_adjustment_shard_count,
            "status": "ready",
        }

    def drain_shard(self, *, shard_id: int, limit: int | None = None) -> dict[str, Any]:
        """Claim and apply one bounded, retryable page of materialized work."""
        shard_count = self._settings.openai_cost_adjustment_shard_count
        if isinstance(shard_id, bool) or not 0 <= int(shard_id) < shard_count:
            raise ValueError(f"shard_id must be an integer from 0 through {shard_count - 1}.")
        page_size = int(limit or self._settings.openai_cost_adjustment_batch_size)
        page_size = max(1, min(page_size, self._settings.openai_cost_adjustment_batch_size))
        now = datetime.now(timezone.utc)
        client = self._firestore_client_factory()
        work_collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        candidates = []
        try:
            from google.cloud.firestore_v1.base_query import FieldFilter

            candidates.extend(
                work_collection.where(filter=FieldFilter("record_type", "==", "customer_adjustment"))
                .where(filter=FieldFilter("shard_id", "==", int(shard_id)))
                .where(filter=FieldFilter("status", "==", "pending"))
                .where(filter=FieldFilter("next_attempt_at", "<=", now))
                .order_by("next_attempt_at")
                .limit(page_size)
                .stream()
            )
            if len(candidates) < page_size:
                candidates.extend(
                    work_collection.where(filter=FieldFilter("record_type", "==", "customer_adjustment"))
                    .where(filter=FieldFilter("shard_id", "==", int(shard_id)))
                    .where(filter=FieldFilter("status", "==", "processing"))
                    .where(filter=FieldFilter("lease_expires_at", "<=", now))
                    .order_by("lease_expires_at")
                    .limit(page_size - len(candidates))
                    .stream()
                )
        except (AttributeError, ImportError, ModuleNotFoundError):
            # Only test doubles should need this fallback; production Firestore
            # uses the indexed bounded queries above.
            for snapshot in work_collection.stream():
                data = snapshot.to_dict() or {}
                if data.get("record_type") != "customer_adjustment" or data.get("shard_id") != int(shard_id):
                    continue
                if data.get("status") == "pending" and _as_utc(data.get("next_attempt_at")) <= now:
                    candidates.append(snapshot)
                elif data.get("status") == "processing" and _as_utc(data.get("lease_expires_at")) <= now:
                    candidates.append(snapshot)
                if len(candidates) >= page_size:
                    break

        claimed = []
        for snapshot in candidates:
            token = uuid.uuid4().hex
            claim = self._claim(client, snapshot.reference, token, now)
            if claim is not None:
                claimed.append((snapshot.reference, claim, token))

        completed = failed = charged = debt_added = refunded = 0
        concurrency = max(1, min(self._settings.openai_cost_adjustment_concurrency, len(claimed) or 1))
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = [
                executor.submit(self._apply_claimed, client, ref, data, token)
                for ref, data, token in claimed
            ]
            for future in as_completed(futures):
                try:
                    outcome = future.result()
                    if outcome:
                        completed += 1
                        charged += outcome.get("charged_nanos", 0)
                        debt_added += outcome.get("debt_added_nanos", 0)
                        refunded += outcome.get("refunded_nanos", 0)
                except Exception as exc:
                    failed += 1
                    LOGGER.exception(
                        "OpenAI customer adjustment work item failed and was returned to the queue."
                    )
        return {
            "shard_id": int(shard_id),
            "shard_count": shard_count,
            "candidate_count": len(candidates),
            "claimed_count": len(claimed),
            "completed_count": completed,
            "failed_count": failed,
            "charged_nanos": charged,
            "debt_added_nanos": debt_added,
            "refunded_nanos": refunded,
            "batch_size": page_size,
            "concurrency": concurrency,
            "has_pending_work": self._has_pending_work(work_collection, int(shard_id)),
        }

    @staticmethod
    def _has_pending_work(work_collection: Any, shard_id: int) -> bool:
        try:
            from google.cloud.firestore_v1.base_query import FieldFilter

            return next(
                iter(
                    work_collection.where(
                        filter=FieldFilter("record_type", "==", "customer_adjustment")
                    )
                    .where(filter=FieldFilter("shard_id", "==", shard_id))
                    .where(filter=FieldFilter("status", "==", "pending"))
                    .limit(1)
                    .stream()
                ),
                None,
            ) is not None
        except (AttributeError, ImportError, ModuleNotFoundError):
            return any(
                (snapshot.to_dict() or {}).get("record_type") == "customer_adjustment"
                and (snapshot.to_dict() or {}).get("shard_id") == shard_id
                and (snapshot.to_dict() or {}).get("status") == "pending"
                for snapshot in work_collection.stream()
            )

    def _claim(self, client: Any, work_ref: Any, token: str, now: datetime) -> dict[str, Any] | None:
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _write(transaction: Any) -> dict[str, Any] | None:
            snapshot = get_transaction_document_snapshot(transaction, work_ref)
            if not snapshot.exists:
                return None
            data = snapshot.to_dict() or {}
            due = data.get("status") == "pending" and _as_utc(data.get("next_attempt_at")) <= now
            expired = data.get("status") == "processing" and _as_utc(data.get("lease_expires_at")) <= now
            if not (due or expired):
                return None
            manifest_ref = client.collection(
                self._settings.openai_cost_adjustment_work_collection
            ).document(f"day_{data.get('manifest_id')}")
            manifest_snapshot = get_transaction_document_snapshot(transaction, manifest_ref)
            manifest = manifest_snapshot.to_dict() or {}
            if not manifest_snapshot.exists or manifest.get("status") != "ready":
                return None
            if manifest.get("generation") != data.get("generation"):
                transaction.set(
                    work_ref,
                    {
                        "status": "superseded",
                        "claim_token": None,
                        "lease_expires_at": None,
                        "superseded_at": now,
                        "updated_at": now,
                    },
                    merge=True,
                )
                return None
            transaction.set(
                work_ref,
                {
                    "status": "processing",
                    "claim_token": token,
                    "lease_expires_at": now + timedelta(seconds=_LEASE_SECONDS),
                    "attempt_count": int(data.get("attempt_count", 0)) + 1,
                    "updated_at": now,
                },
                merge=True,
            )
            return data

        return _write(transaction)

    def _apply_claimed(self, client: Any, work_ref: Any, data: dict[str, Any], token: str) -> dict[str, int] | None:
        try:
            result = self._wallet_adjustment_service.apply_sync(
                billing_subject_id=str(data["billing_subject_id"]),
                owner_uid=str(data["owner_uid"]),
                project_id=str(data["project_id"]),
                day_start=datetime.combine(
                    date.fromisoformat(str(data["cost_day"])),
                    datetime.min.time(),
                    tzinfo=timezone.utc,
                ),
                provider_actual_cost_nanos=0,
                provisional_assessed_cost_nanos=0,
                component_settlements=data["component_settlements"],
                work_manifest_id=str(data["manifest_id"]),
                work_generation=str(data["generation"]),
            )
            if result.failed_components:
                raise RetryableWorkerError(
                    "One or more materialized allocation components could not persist their evidence."
                )
            self._finish(client, work_ref, token, result=None)
            return {
                "charged_nanos": result.charged_nanos,
                "debt_added_nanos": result.debt_added_nanos,
                "refunded_nanos": result.refunded_nanos,
            }
        except Exception as exc:
            self._retry(client, work_ref, token, exc)
            raise

    def _finish(self, client: Any, work_ref: Any, token: str, *, result: Any) -> None:
        self._update_claim(client, work_ref, token, {
            "status": "complete",
            "claim_token": None,
            "lease_expires_at": None,
            "completed_at": datetime.now(timezone.utc),
            "last_error_type": None,
            "last_result": result,
        })

    def _retry(self, client: Any, work_ref: Any, token: str, error: Exception) -> None:
        self._update_claim(client, work_ref, token, {
            "status": "pending",
            "claim_token": None,
            "lease_expires_at": None,
            "next_attempt_at": datetime.now(timezone.utc) + timedelta(seconds=_RETRY_SECONDS),
            "last_error_type": type(error).__name__,
            "last_error_at": datetime.now(timezone.utc),
        })

    @staticmethod
    def _update_claim(client: Any, work_ref: Any, token: str, updates: dict[str, Any]) -> None:
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _write(transaction: Any) -> None:
            snapshot = get_transaction_document_snapshot(transaction, work_ref)
            if not snapshot.exists:
                return
            current = snapshot.to_dict() or {}
            if current.get("status") != "processing" or current.get("claim_token") != token:
                return
            transaction.set(work_ref, {**updates, "updated_at": datetime.now(timezone.utc)}, merge=True)

        _write(transaction)


def _weight_manifest(component_settlements: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    output: dict[str, dict[str, Any]] = {}
    for component, settlement in component_settlements.items():
        for evidence in settlement.get("allocation_evidence", []):
            if not isinstance(evidence, dict):
                continue
            key = "|".join(
                str(value or "")
                for value in (
                    component,
                    evidence.get("weight_kind"),
                    evidence.get("container_size"),
                    evidence.get("provider_row_index"),
                )
            )
            output[key] = {
                "component_key": component,
                "weight_kind": evidence.get("weight_kind"),
                "container_size": evidence.get("container_size"),
                "provider_row_index": evidence.get("provider_row_index"),
                "customer_weight": evidence.get("customer_weight"),
                "denominator": evidence.get("customer_weight_total"),
                "allocation_basis": evidence.get("allocation_basis"),
                "allocated_cost_nanos": evidence.get("allocated_cost_nanos"),
            }
    return output


def _denominator_manifest(allocation_weights: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    output: dict[str, dict[str, Any]] = {}
    for key, weight in allocation_weights.items():
        output[key] = {
            field: weight.get(field)
            for field in (
                "component_key",
                "weight_kind",
                "container_size",
                "provider_row_index",
                "denominator",
                "allocation_basis",
            )
        }
    return output


def _manifest_id(project_id: str, day: datetime) -> str:
    return hashlib.sha256(f"{project_id}:{day.date().isoformat()}".encode("utf-8")).hexdigest()


def _work_item_id(project_id: str, day: datetime, subject_id: str) -> str:
    return hashlib.sha256(
        f"{project_id}:{day.date().isoformat()}:{subject_id}".encode("utf-8")
    ).hexdigest()


def _shard_id(subject_id: str, shard_count: int) -> int:
    digest = hashlib.sha256(subject_id.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % max(1, int(shard_count))


def _fingerprint(value: Any) -> str:
    serialized = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _as_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return datetime.min.replace(tzinfo=timezone.utc)
