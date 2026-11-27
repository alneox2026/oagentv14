locals {
  # Large payload maps and transcript strings are written/read as document
  # data, never used as query predicates. Exempting the parent map also
  # exempts its nested fields, while query and shard fields retain indexes.
  firestore_payload_index_exemptions = {
    for exemption in [
      { collection = var.firestore_billing_ledger_collection, field = "usage" },
      { collection = var.firestore_billing_ledger_collection, field = "pricing" },
      { collection = var.firestore_billing_ledger_collection, field = "pricing_snapshot" },
      { collection = var.firestore_billing_ledger_collection, field = "token_counts" },
      { collection = var.firestore_billing_ledger_collection, field = "billable_tokens" },
      { collection = var.firestore_billing_ledger_collection, field = "infrastructure_metering" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_model" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_estimated_cost_breakdown_usd" },
      { collection = var.firestore_billing_reservations_collection, field = "pricing_snapshot" },
      { collection = var.firestore_session_turn_claims_collection, field = "pricing_snapshot" },
      { collection = var.firestore_threads_collection, field = "last_user_message" },
      { collection = var.firestore_threads_collection, field = "last_assistant_message" },
      { collection = var.firestore_threads_collection, field = "openai_pricing_snapshot" },
      { collection = var.firestore_messages_subcollection, field = "text" },
      { collection = var.firestore_messages_subcollection, field = "metadata" },
      { collection = var.firestore_messages_subcollection, field = "usage" },
      { collection = var.firestore_openai_costs_collection, field = "line_items" },
      { collection = var.firestore_openai_costs_collection, field = "line_item_allocation_evidence" },
      { collection = var.firestore_openai_costs_collection, field = "allocation_fallbacks" },
      { collection = var.firestore_openai_costs_collection, field = "web_search_allocation" },
      { collection = var.firestore_openai_costs_collection, field = "container_allocation" },
      { collection = var.firestore_openai_costs_collection, field = "component_reconciliation" },
      { collection = var.firestore_openai_costs_collection, field = "wallet_adjustments" },
      { collection = var.firestore_openai_cost_allocations_collection, field = "component_settlements" },
      { collection = var.firestore_openai_cost_allocations_collection, field = "allocation_evidence" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "source_evidence" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "component_settlements" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "allocation_weights" },
      { collection = var.firestore_bigquery_usage_outbox_collection, field = "fact" },
    ] : "${exemption.collection}/${exemption.field}" => exemption
    if (
      exemption.collection != var.firestore_bigquery_usage_outbox_collection ||
      contains(["bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode)
    )
  }
}

resource "google_firestore_field" "payload_index_exemption" {
  for_each = local.firestore_payload_index_exemptions

  project    = var.project_id
  database   = "(default)"
  collection = each.value.collection
  field      = each.value.field

  # Empty index_config disables ascending, descending, and array indexes for
  # this unqueried payload field. Composite indexes remain independently
  # managed by the google_firestore_index resources.
  index_config {}

  depends_on = [google_project_service.apis]
}
