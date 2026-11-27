from datetime import date, datetime, timezone
import json

from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
    BigQueryCostAllocationService,
    BigQueryUsageAggregationService,
    _allocation_sql,
    _format_bigquery_numeric,
    usage_fact_from_ledger,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    _bigquery_allocation_report,
    _shadow_totals_match,
    _shadow_usage_totals,
)


def test_usage_fact_is_compact_and_preserves_server_billing_identity():
    fact = usage_fact_from_ledger(
        {
            "turn_id": "turn-1",
            "billing_subject_id": "customer-1",
            "uid": "uid-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 23, 23, 30, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "pricing_version": "rates-7",
            "estimated_cost_usd_nanos": 12345,
            "billable_tokens": {
                "input_uncached": 10,
                "input_cached": 20,
                "input_cache_write": 30,
                "output_including_reasoning": 40,
            },
            "usage": {
                "estimated_cost_complete": True,
                "provider_resource_usage": {
                    "attribution_complete": True,
                    "web_search_calls": 2,
                    "openai_root_agent_turn_duration_ms": 1200,
                    "openai_root_agent_turn_count": 1,
                    "openai_root_agent_turn_duration_complete": True,
                },
            },
            "openai_environment_type": "openai_hosted",
            "openai_container_size": "medium",
        },
        project_id="proj_test123",
        revision=3,
        recorded_at=datetime(2026, 11, 24, 1, 0, tzinfo=timezone.utc),
    )

    assert fact["usage_day"] == "2026-11-23"
    assert fact["billing_subject_id"] == "customer-1"
    assert fact["owner_uid"] == "uid-1"
    assert fact["revision"] == 3
    assert fact["input_cache_write_tokens"] == 30
    assert fact["web_search_calls"] == 2
    assert fact["root_turn_duration_ms"] == 1200
    assert fact["environment_type"] == "openai_hosted"
    assert fact["token_usage_complete"] is True
    assert "prompt" not in fact and "response" not in fact


def test_shadow_aggregate_parity_compares_all_cost_relevant_totals():
    users = {
        "customer-1": {
            "ledger_turn_count": 2,
            "ledger_session_ids": {"session-1"},
            "web_search_calls": 3,
            "models": {
                "gpt-6-luna": {
                    "estimated_cost_nanos": 123,
                    "input_uncached_tokens": 10,
                    "input_cached_tokens": 20,
                    "input_cache_write_tokens": 30,
                    "output_tokens": 40,
                }
            },
        }
    }
    local = _shadow_usage_totals(users)
    assert local == {
        "customer_count": 1,
        "turn_count": 2,
        "local_estimate_nanos": 123,
        "input_uncached_tokens": 10,
        "input_cached_tokens": 20,
        "input_cache_write_tokens": 30,
        "output_tokens": 40,
        "web_search_calls": 3,
        "session_count": 1,
    }
    assert _shadow_totals_match(local, local) is True
    assert _shadow_totals_match(local, {**local, "web_search_calls": 4}) is False


def test_bigquery_allocation_sql_uses_exact_checks_and_duration_proxy():
    sql = _allocation_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )

    assert "FROM `project_test.usage_test.daily_customer_usage`" in sql
    assert "FROM `project_test.usage_test.daily_session_usage`" in sql
    assert "provider_token_quantity_mismatch" in sql
    assert "web_search_quantity_mismatch" in sql
    assert "@container_source_complete IS NOT TRUE" in sql
    assert "duration_weight_ms" in sql
    assert "duration_weighted_provider_root_agent_turn_time_proxy" in sql
    assert "FALSE AS weight_is_container_runtime" in sql


def test_authoritative_bigquery_allocator_streams_customer_targets(monkeypatch, request):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    summary = {"status": "partial_review", "allocated_cost_nanos": 7}
    first_row = {
        "summary_json": json.dumps(summary),
        "billing_subject_id": "customer-a",
        "owner_uid": "uid-a",
        "component_targets_json": json.dumps(
            [
                {
                    "component_key": "hosted_container_sessions|medium",
                    "provider_actual_cost_nanos": 7,
                    "provisional_assessed_cost_nanos": 0,
                    "allocation_evidence_json": json.dumps(
                        [
                            {
                                "allocation_basis": "provider_root_agent_turn_elapsed_ms_by_session",
                                "session_duration_weight_evidence_json": json.dumps(
                                    [
                                        {
                                            "session_id": "session-a",
                                            "billing_subject_id": "customer-a",
                                            "owner_uid": "uid-a",
                                            "environment_type": "openai_hosted",
                                            "container_size": "medium",
                                            "active_day": "2026-11-23",
                                            "duration_weight_ms": 2500,
                                            "duration_weight_complete": True,
                                            "duration_weight_source": "openai_turn_started_at_completed_at",
                                            "weight_is_container_runtime": False,
                                            "session_allocated_cost_nanos": 7,
                                        }
                                    ]
                                ),
                            }
                        ]
                    ),
                }
            ]
        ),
    }
    second_row = {
        "summary_json": None,
        "billing_subject_id": "customer-b",
        "owner_uid": "uid-b",
        "component_targets_json": json.dumps(
            [
                {
                    "component_key": "web_search_calls",
                    "provider_actual_cost_nanos": 3,
                    "provisional_assessed_cost_nanos": 0,
                    "allocation_evidence_json": "[]",
                }
            ]
        ),
    }

    class FakeJob:
        job_id = "job-1"

        def result(self, page_size):
            assert page_size == 1000
            return iter([first_row, second_row])

    class FakeClient:
        def query(self, sql, *, job_config, location):
            self.sql = sql
            self.job_config = job_config
            self.location = location
            return FakeJob()

    client = FakeClient()
    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: client)
    summary_result, customer_rows = allocator.allocate_day(
        usage_day=datetime(2026, 11, 23, tzinfo=timezone.utc).date(),
        provider_rows=[
            {
                "line_item": "container usage, 4gb",
                "api_source": "agents_api",
                "amount_usd": "0.00000007",
                "provider_quantity": "0.5832",
                "provider_quantity_unit": "duration_minutes",
                "semantic_quantity_unit": None,
                "semantic_quantity_unit_source": None,
            }
        ],
        source_summary={"missing_session_id_turn_count": 0, "unattributed_turn_count": 0},
    )

    rows = list(customer_rows)
    assert summary_result == summary
    assert rows[0][0:2] == ("customer-a", {"owner_uid": "uid-a"})
    evidence = rows[0][2]["hosted_container_sessions|medium"]["allocation_evidence"][0]
    assert evidence["session_duration_weight_evidence"][0]["duration_weight_ms"] == 2500
    assert evidence["session_duration_weight_evidence"][0]["weight_is_container_runtime"] is False
    assert rows[1][0] == "customer-b"
    assert client.location == "US"
    parameters = {parameter.name: parameter.value for parameter in client.job_config.query_parameters}
    provider_rows = json.loads(parameters["provider_rows_json"])
    assert provider_rows[0]["provider_quantity"] == "0.5832"
    assert provider_rows[0]["provider_quantity_unit"] == "duration_minutes"
    assert parameters["container_source_complete"] is True


def test_bigquery_web_search_report_does_not_mark_unallocated_non_agent_row_verified():
    components, line_items, web_search, container = _bigquery_allocation_report(
        {
            "component_statuses_json": "[]",
            "line_item_evidence_json": json.dumps(
                [
                    {
                        "row_index": 0,
                        "line_item": "web search tool calls",
                        "api_source": "other_source",
                        "weight_kind": "web_search_calls",
                        "allocation_status": "unallocated",
                        "allocation_reason": "non_agents_api_cost_source",
                        "provider_amount_nanos": 20,
                        "provider_call_count": None,
                        "provider_quantity": "2",
                        "provider_quantity_unit": "tokens",
                    }
                ]
            ),
            "local_web_search_calls": 0,
            "web_search_counts_match": True,
            "hosted_session_count": 0,
            "hosted_duration_complete_count": 0,
            "hosted_duration_weight_total_ms": 0,
        },
        datetime(2026, 11, 23, tzinfo=timezone.utc).date(),
    )

    assert components == {}
    assert line_items[0]["provider_quantity_unit"] == "tokens"
    assert web_search["status"] == "manual_review"
    assert container["weight_is_container_runtime"] is False


def test_bigquery_sql_fixes_and_numeric_formatting(monkeypatch, request) -> None:
    from decimal import Decimal

    assert _format_bigquery_numeric(Decimal("0.000000001")) == "0.000000001"
    assert _format_bigquery_numeric("1E-7") == "0.0000001"
    assert _format_bigquery_numeric("12.34500") == "12.345"
    assert _format_bigquery_numeric("NaN") is None
    assert _format_bigquery_numeric(None) is None

    sql = _allocation_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )
    assert "STARTS_WITH(c.component_key, 'cache_write_proxy_tokens|')" in sql
    assert "p.component_key IS NULL AND l.component_key IS NOT NULL" in sql
    assert "IF(r.weight_kind = 'hosted_container_sessions', 'duration_weighted_provider_root_agent_turn_time_proxy', NULL) AS allocation_policy" in sql

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    executed_queries: list[str] = []

    class FakeQueryJob:
        def __init__(self, rows):
            self._rows = rows

        def result(self):
            return self._rows

    class FakeBQClient:
        def query(self, query_sql, job_config=None, location=None):
            del job_config, location
            executed_queries.append(query_sql)
            return FakeQueryJob(
                [
                    {
                        "customer_count": 1,
                        "ledger_turn_count": 1,
                        "reservation_turn_count": 1,
                        "orphan_reservation_count": 0,
                    }
                ]
            )

    summary = BigQueryUsageAggregationService(
        bigquery_client_factory=lambda: FakeBQClient()
    ).refresh_day(date(2026, 11, 23))

    assert summary["customer_count"] == 1
    assert len(executed_queries) == 1
    refresh_sql = executed_queries[0]
    assert "CAST(NULL AS BOOL) AS duration_attribution_complete" in refresh_sql
    assert "NOT COALESCE(duration_attribution_complete, FALSE)" in refresh_sql
    assert "DATE_SUB(@usage_day, INTERVAL 1 DAY) AND DATE_ADD(@usage_day, INTERVAL 1 DAY)" in refresh_sql
    assert "r.usage_day = @usage_day" in refresh_sql
