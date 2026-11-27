from decimal import Decimal
from datetime import datetime, timezone

from common.openai_cost_allocation import (
    POLICY_VERSION,
    allocate_integer,
    cost_line_item_weight_kind,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    OpenAICostReconciliationService,
)


def _container_session_evidence(session_id: str, subject_id: str, owner_uid: str):
    return {
        "session_id": session_id,
        "billing_subject_id": subject_id,
        "owner_uid": owner_uid,
        "environment_type": "openai_hosted",
        "container_size": "medium",
        "session_created_at": datetime(2026, 11, 15, tzinfo=timezone.utc),
        "active_day": "2026-11-15",
        "activity_basis": ["session_created_in_cost_day"],
        "duration_weight_ms": 1000,
        "duration_weight_complete": True,
        "duration_weight_source": "openai_turn_started_at_completed_at",
        "duration_weight_resolution_ms": 1000,
    }


def test_largest_remainder_allocation_is_exact_and_stable():
    weights = {"customer-b": 1, "customer-a": 1, "customer-c": 1}

    result = allocate_integer(5, weights)

    assert result == {"customer-a": 2, "customer-b": 2, "customer-c": 1}
    assert sum(result.values()) == 5


def test_policy_classifies_provider_line_items():
    assert POLICY_VERSION == "openai-provider-cost-allocation-v11-root-turn-duration-proxy"
    assert cost_line_item_weight_kind("gpt-6-luna, cache writes") == "cache_write_proxy_tokens"
    assert cost_line_item_weight_kind("gpt-6-luna cached input") == "input_cached_tokens"
    assert cost_line_item_weight_kind("gpt-6-luna output") == "output_tokens"
    assert cost_line_item_weight_kind("web search tool calls") == "web_search_calls"
    assert cost_line_item_weight_kind("container usage, 4gb") == "hosted_container_sessions"
    assert cost_line_item_weight_kind("other provider resource") == "unrecognized_provider_cost"


def test_known_provider_line_items_allocate_and_unknown_items_remain_unallocated():
    users = {
        "customer-a": {
            "owner_uid": "owner-a",
            "web_search_calls": 3,
            "container_session_attribution_complete": True,
            "hosted_container_sessions_by_size": {"medium": {"session-a"}},
            "hosted_container_duration_weights_by_size": {
                "medium": {"session-a": 1000}
            },
            "hosted_container_session_evidence_by_size": {
                "medium": {
                    "session-a": _container_session_evidence(
                        "session-a", "customer-a", "owner-a"
                    )
                }
            },
            "provider_resource_usage_attribution_complete": True,
            "models": {
                "gpt-6-luna": {
                    "input_uncached_tokens": 100,
                    "input_cached_tokens": 50,
                    "input_tokens": 150,
                    "output_tokens": 10,
                    "estimated_cost_nanos": 1_000,
                }
            },
        },
        "customer-b": {
            "owner_uid": "owner-b",
            "web_search_calls": 1,
            "container_session_attribution_complete": True,
            "hosted_container_sessions_by_size": {
                "medium": {"session-b1", "session-b2", "session-b3"}
            },
            "hosted_container_duration_weights_by_size": {
                "medium": {
                    "session-b1": 1000,
                    "session-b2": 1000,
                    "session-b3": 1000,
                }
            },
            "hosted_container_session_evidence_by_size": {
                "medium": {
                    session_id: _container_session_evidence(
                        session_id, "customer-b", "owner-b"
                    )
                    for session_id in ("session-b1", "session-b2", "session-b3")
                }
            },
            "provider_resource_usage_attribution_complete": True,
            "models": {
                "gpt-6-luna": {
                    "input_uncached_tokens": 300,
                    "input_cached_tokens": 150,
                    "input_tokens": 450,
                    "output_tokens": 30,
                    "estimated_cost_nanos": 3_000,
                }
            },
        },
    }
    rows = [
        {
            "amount_usd": Decimal("0.000004"),
            "api_source": "agents_api",
            "line_item": "gpt-6-luna input tokens",
            "provider_quantity": 400,
            "provider_quantity_unit": "tokens",
        },
        {
            "amount_usd": Decimal("0.000002"),
            "api_source": "agents_api",
            "line_item": "gpt-6-luna cached input",
            "provider_quantity": 200,
            "provider_quantity_unit": "tokens",
        },
        {"amount_usd": Decimal("0.000001"), "api_source": "agents_api", "line_item": "gpt-6-luna cache writes"},
        {
            "amount_usd": Decimal("0.000003"),
            "api_source": "agents_api",
            "line_item": "web search tool calls",
            "quantity": 4,
            "quantity_unit": "tokens",
            "provider_quantity": 4,
            "provider_quantity_unit": "tokens",
            "semantic_quantity_unit": "calls",
            "semantic_quantity_unit_source": "middleware_inferred_from_line_item",
        },
        {
            "amount_usd": Decimal("0.000004"),
            "api_source": "agents_api",
            "line_item": "container usage, 4gb",
            "quantity": Decimal("5"),
            "quantity_unit": "duration_minutes",
            "provider_quantity_unit": "duration_minutes",
        },
        {
            "amount_usd": Decimal("0.000002"),
            "api_source": "agents_api",
            "line_item": "gpt-6-luna output",
            "provider_quantity": 40,
            "provider_quantity_unit": "tokens",
        },
        {"amount_usd": Decimal("0.000002"), "api_source": "agents_api", "line_item": "other resource"},
    ]

    shares, fallbacks, unallocated = OpenAICostReconciliationService._allocate_cost_rows(
        rows, users
    )

    assert shares == {"customer-a": 5_500, "customer-b": 10_500}
    assert sum(shares.values()) == 16_000
    assert fallbacks == {"unrecognized_provider_cost_line_item": 1}
    assert unallocated == 2_000
    details = OpenAICostReconciliationService._allocate_cost_rows_detailed(rows, users)
    search_evidence = next(
        evidence
        for evidence in details[5]
        if evidence["line_item"] == "web search tool calls"
    )
    assert search_evidence["allocation_status"] == "allocated"
    assert search_evidence["allocation_basis"] == "completed_web_search_calls"
    assert search_evidence["customer_weight_total"] == 4
    assert search_evidence["customer_count"] == 2
    assert search_evidence["provider_quantity"] == 4
    assert search_evidence["provider_quantity_unit"] == "tokens"
    assert search_evidence["semantic_quantity_unit"] == "calls"
    assert details[6]["local_completed_call_count"] == 4
    assert details[6]["source_checks"][0]["provider_quantity_total"] == 4
    assert details[6]["status"] == "matched"
    assert {
        subject: next(
            evidence["allocated_cost_nanos"]
            for evidence in subject_evidence
            if evidence["line_item"] == "web search tool calls"
        )
        for subject, subject_evidence in details[3].items()
    } == {"customer-a": 2_250, "customer-b": 750}
    container_evidence = {
        subject: next(
            evidence
            for evidence in subject_evidence
            if evidence["line_item"] == "container usage, 4gb"
        )
        for subject, subject_evidence in details[3].items()
    }
    assert {
        subject: evidence["allocated_cost_nanos"]
        for subject, evidence in container_evidence.items()
    } == {"customer-a": 1_000, "customer-b": 3_000}
    assert {
        subject: [
            row["session_allocated_cost_nanos"]
            for row in evidence["session_duration_weight_evidence"]
        ]
        for subject, evidence in container_evidence.items()
    } == {"customer-a": [1_000], "customer-b": [1_000, 1_000, 1_000]}


def test_missing_token_category_weight_is_not_replaced_with_model_cost_weight():
    users = {
        "customer-a": {
            "models": {
                "gpt-6-luna": {
                    "input_uncached_tokens": 0,
                    "estimated_cost_nanos": 5_000,
                }
            }
        },
        "customer-b": {
            "models": {
                "gpt-6-luna": {
                    "input_uncached_tokens": 0,
                    "estimated_cost_nanos": 15_000,
                }
            }
        },
    }
    rows = [
        {
            "amount_usd": Decimal("0.00000020"),
            "api_source": "agents_api",
            "line_item": "gpt-6-luna input tokens",
            "provider_quantity": 0,
            "provider_quantity_unit": "tokens",
        }
    ]

    shares, fallbacks, unallocated = OpenAICostReconciliationService._allocate_cost_rows(
        rows, users
    )

    assert shares == {}
    assert fallbacks["input_uncached_tokens_missing_customer_weight"] == 1
    assert unallocated == 200


def test_tool_costs_remain_unallocated_when_attribution_is_missing():
    users = {
        "customer-a": {
            "web_search_calls": 0,
            "models": {
                "gpt-6-luna": {"estimated_cost_nanos": 2},
            },
        },
        "customer-b": {
            "web_search_calls": 0,
            "models": {
                "gpt-6-luna": {"estimated_cost_nanos": 6},
            },
        },
    }
    rows = [{
        "amount_usd": Decimal("0.00000008"),
        "api_source": "agents_api",
        "line_item": "web search tool calls",
        "quantity": 1,
        "quantity_unit": "tokens",
        "provider_quantity": 1,
        "provider_quantity_unit": "tokens",
        "semantic_quantity_unit": "calls",
        "semantic_quantity_unit_source": "middleware_inferred_from_line_item",
    }]

    shares, fallbacks, unallocated = OpenAICostReconciliationService._allocate_cost_rows(
        rows, users
    )

    assert shares == {}
    assert fallbacks == {"web_search_quantity_mismatch": 1}
    assert unallocated == 80


def test_missing_provider_search_rows_block_day_allocation():
    users = {
        "customer-a": {
            "web_search_calls": 2,
            "provider_resource_usage_attribution_complete": True,
            "models": {
                "gpt-6-luna": {
                    "input_uncached_tokens": 100,
                    "input_cached_tokens": 0,
                    "input_tokens": 100,
                    "output_tokens": 0,
                    "estimated_cost_nanos": 1_000,
                }
            },
        }
    }
    rows = [
        {
            "amount_usd": Decimal("0.000001"),
            "api_source": "agents_api",
            "line_item": "gpt-6-luna input tokens",
                "provider_quantity": 100,
                "provider_quantity_unit": "tokens",
        }
    ]

    details = OpenAICostReconciliationService._allocate_cost_rows_detailed(rows, users)

    assert details[1] == {"web_search_provider_rows_missing": 1}
    assert details[6]["status"] == "manual_review"
    assert details[6]["issues"] == ["web_search_provider_rows_missing"]


def test_web_search_attribution_must_be_complete_even_when_counts_match():
    users = {
        "customer-a": {
            "web_search_calls": 1,
            "provider_resource_usage_attribution_complete": False,
            "models": {},
        }
    }
    rows = [
        {
            "amount_usd": Decimal("0.00000010"),
            "api_source": "agents_api",
            "line_item": "web search tool calls",
            "quantity": 1,
            "quantity_unit": "tokens",
            "provider_quantity": 1,
            "provider_quantity_unit": "tokens",
            "semantic_quantity_unit": "calls",
            "semantic_quantity_unit_source": "middleware_inferred_from_line_item",
        }
    ]

    shares, fallbacks, unallocated = OpenAICostReconciliationService._allocate_cost_rows(
        rows, users
    )

    assert shares == {}
    assert fallbacks == {"web_search_usage_attribution_incomplete": 1}
    assert unallocated == 100


def test_web_search_without_provider_quantity_or_unit_is_unallocated():
    users = {
        "customer-a": {
            "web_search_calls": 1,
            "provider_resource_usage_attribution_complete": True,
            "models": {},
        }
    }
    rows = [
        {
            "amount_usd": Decimal("0.00000010"),
            "api_source": "agents_api",
            "line_item": "web search tool calls",
            "quantity": None,
            "quantity_unit": "tokens",
            "provider_quantity": None,
            "provider_quantity_unit": None,
            "semantic_quantity_unit": "calls",
            "semantic_quantity_unit_source": "middleware_inferred_from_line_item",
        }
    ]

    shares, fallbacks, unallocated = OpenAICostReconciliationService._allocate_cost_rows(
        rows, users
    )

    assert shares == {}
    assert fallbacks == {"web_search_provider_quantity_invalid": 1}
    assert unallocated == 100


def test_billing_usage_for_day_pairs_cross_midnight_reservation_and_ledger(
    monkeypatch, request
) -> None:
    from services.agent_persistence_worker_v3.app.core.config import get_settings

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project-test")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "firestore")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    settings = get_settings()
    service = OpenAICostReconciliationService()

    day1_start = datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc)
    day2_start = datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)
    day2_end = datetime(2026, 11, 17, 0, 0, tzinfo=timezone.utc)

    documents = {
        (settings.billing_ledger_collection, "turn-midnight"): {
            "turn_id": "turn-midnight",
            "billing_subject_id": "customer-1",
            "uid": "user-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 16, 0, 0, 2, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "estimated_cost_usd_nanos": 1000,
            "billable_tokens": {
                "input_uncached": 10,
                "input_cached": 0,
                "input_cache_write": 0,
                "output_including_reasoning": 5,
            },
            "usage": {
                "estimated_cost_complete": True,
                "provider_resource_usage": {
                    "attribution_complete": True,
                    "web_search_calls": 0,
                    "openai_root_agent_turn_duration_ms": 2000,
                    "openai_root_agent_turn_count": 1,
                    "openai_root_agent_turn_duration_complete": True,
                    "openai_root_agent_turn_duration_source": "openai_turn_started_at_completed_at",
                },
            },
            "openai_environment_type": "openai_hosted",
            "openai_container_size": "medium",
            "openai_session_attribution_version": 1,
            "openai_session_created_at": datetime(2026, 11, 15, 23, 59, 58, tzinfo=timezone.utc),
        },
        (settings.billing_reservations_collection, "turn-midnight"): {
            "turn_id": "turn-midnight",
            "reservation_id": "turn-midnight",
            "billing_subject_id": "customer-1",
            "owner_uid": "user-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 15, 23, 59, 58, tzinfo=timezone.utc),
            "status": "settled",
            "usage_reconciliation_status": "complete",
            "estimated_cost_nanos": 1000,
            "billing_assessed_cost_nanos": 1000,
            "billing_model": "gpt-6-luna",
            "billing_estimated_cost_breakdown_usd": {
                "input_uncached": "0.0000006",
                "input_cached": "0",
                "input_cache_write": "0",
                "output_including_reasoning": "0.0000004",
            },
        },
    }

    class FakeSnap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class FakeDocRef:
        def __init__(self, col_name, doc_id):
            self._col = col_name
            self.id = doc_id

        def get(self):
            return FakeSnap(self.id, documents.get((self._col, self.id)))

    class FakeQuery:
        def __init__(self, col_name, filters=()):
            self._col = col_name
            self._filters = list(filters)

        def where(self, *args, **kwargs):
            if "filter" in kwargs:
                ff = kwargs["filter"]
                self._filters.append((ff.field_path, ff.op_string, ff.value))
            elif len(args) == 3:
                self._filters.append(tuple(args))
            return self

        def order_by(self, *_args, **_kwargs):
            return self

        def limit(self, *_args, **_kwargs):
            return self

        def stream(self):
            for (col, doc_id), payload in documents.items():
                if col != self._col:
                    continue
                ok = True
                for field, op, val in self._filters:
                    actual = payload.get(field)
                    if op == ">=" and not (actual is not None and actual >= val):
                        ok = False
                    elif op == "<" and not (actual is not None and actual < val):
                        ok = False
                    elif op == "==" and actual != val:
                        ok = False
                if ok:
                    yield FakeSnap(doc_id, payload)

    class FakeCollection:
        def __init__(self, name):
            self._name = name

        def document(self, doc_id):
            return FakeDocRef(self._name, doc_id)

        def where(self, *args, **kwargs):
            return FakeQuery(self._name).where(*args, **kwargs)

        def order_by(self, *args, **kwargs):
            return FakeQuery(self._name)

        def stream(self):
            return FakeQuery(self._name).stream()

    class FakeClient:
        def collection(self, name):
            return FakeCollection(name)

    day1_users, _, day1_reason = service._billing_usage_for_day(FakeClient(), day1_start, day2_start)
    assert day1_users == {}
    assert day1_reason == "ready"

    day2_users, _, day2_reason = service._billing_usage_for_day(FakeClient(), day2_start, day2_end)
    assert day2_reason == "ready"
    assert day2_users["customer-1"]["ledger_turn_count"] == 1
    assert day2_users["customer-1"]["reservation_turn_count"] == 1
    assert day2_users["customer-1"]["settlement_ready"] is True
