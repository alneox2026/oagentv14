"""Cross-template contract for middleware debits and shared billing credits.

Set ``SHARED_BILLING_TEMPLATE_ROOT`` when the billing template is not checked
out beside this repository. The test uses an in-memory Firestore adapter; it
does not contact Stripe, Firebase, or a deployed service.
"""

from __future__ import annotations

import importlib
import importlib.util
import os
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from common.billing import customer_billing_period_document_id, customer_wallet_document_id
from common.schemas import TurnCompletedEvent
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.billing_batch_settlement import (
    BillingBatchSettlementService,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
    OpenAICostWalletAdjustmentService,
)


class Snapshot:
    def __init__(
        self,
        data: dict[str, Any] | None,
        reference: "DocumentReference | None" = None,
    ):
        self._data = data
        self.reference = reference
        self.exists = data is not None

    def to_dict(self) -> dict[str, Any] | None:
        return dict(self._data) if self._data is not None else None


class DocumentReference:
    def __init__(self, client: "Firestore", collection: str, document_id: str):
        self.client = client
        self.collection = collection
        self.id = document_id
        self.document_id = document_id
        self.key = (collection, document_id)

    def get(self) -> Snapshot:
        return Snapshot(self.client.documents.get(self.key))


class CollectionReference:
    def __init__(self, client: "Firestore", name: str):
        self.client = client
        self.name = name

    def document(self, document_id: str) -> DocumentReference:
        return DocumentReference(self.client, self.name, document_id)

    def stream(self) -> list[Snapshot]:
        return [
            Snapshot(data, self.document(document_id))
            for (collection, document_id), data in self.client.documents.items()
            if collection == self.name
        ]


class Transaction:
    def __init__(self, client: "Firestore"):
        self.client = client

    def get(self, reference: DocumentReference) -> Snapshot:
        return reference.get()

    def create(self, reference: DocumentReference, data: dict[str, Any]) -> None:
        if reference.key in self.client.documents:
            raise RuntimeError(f"document already exists: {reference.key}")
        self.client.documents[reference.key] = dict(data)

    def update(self, reference: DocumentReference, data: dict[str, Any]) -> None:
        if reference.key not in self.client.documents:
            raise RuntimeError(f"document does not exist: {reference.key}")
        self.client.documents[reference.key].update(data)


class Firestore:
    def __init__(self):
        self.documents: dict[tuple[str, str], dict[str, Any]] = {}

    def collection(self, name: str) -> CollectionReference:
        return CollectionReference(self, name)

    def transaction(self) -> Transaction:
        return Transaction(self)


def _run_transaction(client: Firestore, operation):
    return operation(client.transaction())


def _load_shared_billing_modules() -> tuple[ModuleType, ModuleType, ModuleType]:
    configured_root = os.getenv("SHARED_BILLING_TEMPLATE_ROOT", "").strip()
    shared_root = (
        Path(configured_root).expanduser().resolve()
        if configured_root
        else Path(__file__).resolve().parents[3] / "superapp-billing-template"
    )
    if not (shared_root / "services" / "billing_api_v3").is_dir():
        pytest.skip(
            "Shared billing template not found. Set SHARED_BILLING_TEMPLATE_ROOT "
            "to run this cross-template contract check."
        )

    # The middleware's top-level ``services`` package is already imported. Add
    # the sibling billing service directory so its real module can be imported
    # without copying or stubbing the shared billing implementation.
    import services

    shared_services = str(shared_root / "services")
    if shared_services not in services.__path__:
        services.__path__.append(shared_services)

    wallet_credit = importlib.import_module(
        "services.billing_api_v3.app.services.wallet_credit"
    )
    billing_config = importlib.import_module("services.billing_api_v3.app.core.config")
    billing_spec = importlib.util.spec_from_file_location(
        "_shared_billing_common_contract",
        shared_root / "common" / "billing.py",
    )
    if billing_spec is None or billing_spec.loader is None:
        raise RuntimeError("Could not load the shared billing identifier helpers.")
    shared_common = importlib.util.module_from_spec(billing_spec)
    billing_spec.loader.exec_module(shared_common)
    return wallet_credit, billing_config, shared_common


def _turn_event() -> TurnCompletedEvent:
    return TurnCompletedEvent(
        event_id="evt-contract-turn",
        turn_id="turn-contract",
        agent_id="agent-contract",
        user_id="user-contract",
        thread_id="thread-contract",
        session_id="session-contract",
        user_message="question",
        assistant_message="answer",
        created_at=datetime(2026, 11, 15, 12, tzinfo=timezone.utc),
        metadata={
            "request_id": "req-contract",
            "billing": {
                "reservation_id": "turn-contract",
                "billing_subject_id": "user-contract",
                "reserved_amount_nanos": 0,
                "currency": "USD",
            },
        },
    )


def test_middleware_debt_trueup_and_shared_topup_are_one_idempotent_wallet_contract(
    monkeypatch: pytest.MonkeyPatch,
):
    wallet_credit, billing_config, shared_common = _load_shared_billing_modules()
    monkeypatch.setenv("FIRESTORE_CUSTOMER_WALLETS_COLLECTION", "contract_wallets")
    monkeypatch.setenv("FIRESTORE_WALLET_TRANSACTIONS_COLLECTION", "contract_wallet_transactions")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION", "contract_periods")
    monkeypatch.setenv("FIRESTORE_BILLING_RESERVATIONS_COLLECTION", "contract_reservations")
    monkeypatch.setenv("FIRESTORE_BILLING_LEDGER_COLLECTION", "contract_ledger")
    monkeypatch.setenv("FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION", "contract_cost_allocations")
    monkeypatch.setenv("BILLING_BATCH_MAX_TURNS", "1")
    monkeypatch.setenv("MONTHLY_SERVICE_FEE_NANOS", "0")
    get_settings.cache_clear()
    billing_config.get_settings.cache_clear()

    try:
        worker_settings = get_settings()
        central_settings = billing_config.get_settings()
        assert central_settings.wallets_collection == worker_settings.wallets_collection
        assert central_settings.wallet_transactions_collection == worker_settings.wallet_transactions_collection
        assert central_settings.customer_billing_periods_collection == worker_settings.customer_billing_periods_collection

        client = Firestore()
        uid = "user-contract"
        wallet_id = customer_wallet_document_id(uid)
        assert shared_common.customer_wallet_document_id(uid) == wallet_id
        wallet_key = (worker_settings.wallets_collection, wallet_id)
        client.documents[wallet_key] = {
            "schema_version": 1,
            "billing_subject_id": uid,
            "owner_uid": uid,
            "currency": "USD",
            "status": "active",
            "available_credit_nanos": 40_000_000,
            "reserved_credit_nanos": 0,
            "settled_usage_nanos": 0,
            "usage_debt_nanos": 0,
            "lifetime_usage_debt_added_nanos": 0,
            "lifetime_credited_nanos": 0,
            "lifetime_usage_debt_repaid_nanos": 0,
        }
        client.documents[(worker_settings.billing_reservations_collection, "turn-contract")] = {
            "turn_id": "turn-contract",
            "reservation_id": "turn-contract",
            "request_id": "req-contract",
            "billing_subject_id": uid,
            "owner_uid": uid,
            "agent_id": "agent-contract",
            "reserved_amount_nanos": 0,
            "status": "completed_pending",
        }
        client.documents[(worker_settings.billing_ledger_collection, "turn-contract")] = {
            "turn_id": "turn-contract",
            "uid": uid,
            "billing_subject_id": uid,
            "billing_reservation_id": "turn-contract",
            "estimated_cost_usd_nanos": 100_000_000,
            "pricing_model": "gpt-6-luna",
            "pricing_version": "contract-v1",
        }

        event = _turn_event()
        event.usage = {
            "estimated_cost_usd": 0.1,
            "pricing_model": "gpt-6-luna",
            "pricing_version": "contract-v1",
        }
        settlement = BillingBatchSettlementService(
            firestore_client_factory=lambda: client,
            transaction_runner=_run_transaction,
        )
        assert settlement.enqueue_turn_sync(event) is True
        settled = settlement.reconcile_due_sync()
        assert settled.settled_batches == 1
        assert settled.settled_turns == 1

        wallet = client.documents[wallet_key]
        assert wallet["available_credit_nanos"] == 0
        assert wallet["usage_debt_nanos"] == 60_000_000
        assert wallet["settled_usage_nanos"] == 40_000_000
        assert wallet["pending_batch_usage_nanos"] == 0

        true_up = OpenAICostWalletAdjustmentService(
            firestore_client_factory=lambda: client,
            transaction_runner=_run_transaction,
        )
        day = datetime(2026, 11, 15, tzinfo=timezone.utc)
        adjustment = true_up.apply_sync(
            billing_subject_id=uid,
            owner_uid=uid,
            project_id="proj-contract",
            day_start=day,
            provider_actual_cost_nanos=120_000_000,
            provisional_assessed_cost_nanos=100_000_000,
        )
        assert adjustment.delta_nanos == 20_000_000
        assert adjustment.debt_added_nanos == 20_000_000
        assert wallet["usage_debt_nanos"] == 80_000_000

        # This is the same shared primitive called by the central Stripe
        # webhook, using the shared wallet and transaction collections.
        wallet_ref = client.collection(central_settings.wallets_collection).document(wallet_id)
        topup_id = "stripe_topup_cs_contract"
        topup_ref = client.collection(central_settings.wallet_transactions_collection).document(topup_id)

        def apply_topup(gross_credit_nanos: int = 100_000_000):
            return wallet_credit.apply_wallet_credit_in_transaction(
                client.transaction(),
                wallet_ref=wallet_ref,
                wallet_transaction_ref=topup_ref,
                transaction_id=topup_id,
                owner_uid=uid,
                gross_credit_nanos=gross_credit_nanos,
                transaction_fields={"transaction_type": "stripe_topup_credit"},
                processed_at=datetime(2026, 11, 16, tzinfo=timezone.utc),
            )

        credited = apply_topup()
        assert credited.applied is True
        assert credited.usage_debt_repaid_nanos == 80_000_000
        assert credited.net_credit_nanos == 20_000_000
        assert wallet["usage_debt_nanos"] == 0
        assert wallet["available_credit_nanos"] == 20_000_000
        assert wallet["lifetime_usage_debt_repaid_nanos"] == 80_000_000
        assert wallet["lifetime_credited_nanos"] == 100_000_000

        # Re-running the batch worker and retrying true-up/top-up must not
        # create a second debit, true-up,
        # or top-up. A reused top-up id with a different amount must conflict.
        retried_settlement = settlement.reconcile_due_sync()
        assert retried_settlement.settled_batches == 0
        assert retried_settlement.settled_turns == 0
        retry_adjustment = true_up.apply_sync(
            billing_subject_id=uid,
            owner_uid=uid,
            project_id="proj-contract",
            day_start=day,
            provider_actual_cost_nanos=120_000_000,
            provisional_assessed_cost_nanos=100_000_000,
        )
        assert retry_adjustment.status == "unchanged"
        retried_credit = apply_topup()
        assert retried_credit.applied is False
        assert retried_credit.duplicate is True
        with pytest.raises(wallet_credit.BillingApiError) as conflict:
            apply_topup(90_000_000)
        assert conflict.value.status_code == 409
        assert conflict.value.code == "wallet_credit_idempotency_conflict"

        assert wallet["available_credit_nanos"] == 20_000_000
        assert wallet["usage_debt_nanos"] == 0
        transaction_records = [
            record
            for (collection, _), record in client.documents.items()
            if collection == worker_settings.wallet_transactions_collection
        ]
        assert len(transaction_records) == 3
        assert client.documents[(worker_settings.wallet_transactions_collection, topup_id)][
            "usage_debt_repaid_nanos"
        ] == 80_000_000
        period_id = customer_billing_period_document_id(uid, "2026-11")
        period = client.documents[(worker_settings.customer_billing_periods_collection, period_id)]
        assert period["usage_estimated_nanos"] == 120_000_000
        # This period-level collection aggregate is distinct from live wallet
        # debt: the central credit helper does not allocate a repayment to a
        # particular billing period.
        assert period["uncollected_usage_nanos"] == 80_000_000
    finally:
        get_settings.cache_clear()
        billing_config.get_settings.cache_clear()
