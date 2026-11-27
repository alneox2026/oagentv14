locals {
  bigquery_usage_enabled = contains(["bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode)
}

resource "google_bigquery_dataset" "usage" {
  count      = local.bigquery_usage_enabled ? 1 : 0
  project    = var.project_id
  dataset_id = var.bigquery_usage_dataset_id
  location   = var.bigquery_usage_location

  friendly_name = "OpenAI middleware usage"
  description   = "Versioned middleware usage facts and daily customer/session aggregates. Wallet balances remain in Firestore."
  labels = {
    managed_by = "terraform"
    purpose    = "usage-aggregation"
  }

  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_table" "turn_usage_facts" {
  count      = local.bigquery_usage_enabled ? 1 : 0
  project    = var.project_id
  dataset_id = google_bigquery_dataset.usage[0].dataset_id
  table_id   = "turn_usage_facts"
  description = "Append-only, revisioned, content-minimized turn usage facts exported from the durable Firestore outbox."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "usage_day", type = "DATE", mode = "REQUIRED" },
    { name = "turn_id", type = "STRING", mode = "REQUIRED" },
    { name = "revision", type = "INT64", mode = "REQUIRED" },
    { name = "recorded_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "billing_subject_id", type = "STRING", mode = "NULLABLE" },
    { name = "owner_uid", type = "STRING", mode = "NULLABLE" },
    { name = "session_id", type = "STRING", mode = "NULLABLE" },
    { name = "model", type = "STRING", mode = "NULLABLE" },
    { name = "pricing_version", type = "STRING", mode = "NULLABLE" },
    { name = "estimated_cost_usd_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "input_uncached_tokens", type = "INT64", mode = "NULLABLE" },
    { name = "input_cached_tokens", type = "INT64", mode = "NULLABLE" },
    { name = "input_cache_write_tokens", type = "INT64", mode = "NULLABLE" },
    { name = "output_tokens", type = "INT64", mode = "NULLABLE" },
    { name = "token_usage_complete", type = "BOOL", mode = "NULLABLE" },
    { name = "estimated_cost_complete", type = "BOOL", mode = "NULLABLE" },
    { name = "web_search_calls", type = "INT64", mode = "NULLABLE" },
    { name = "resource_usage_attribution_complete", type = "BOOL", mode = "NULLABLE" },
    { name = "root_turn_duration_ms", type = "INT64", mode = "NULLABLE" },
    { name = "root_turn_count", type = "INT64", mode = "NULLABLE" },
    { name = "root_turn_duration_complete", type = "BOOL", mode = "NULLABLE" },
    { name = "root_turn_duration_source", type = "STRING", mode = "NULLABLE" },
    { name = "environment_type", type = "STRING", mode = "NULLABLE" },
    { name = "container_size", type = "STRING", mode = "NULLABLE" },
    { name = "session_created_at", type = "TIMESTAMP", mode = "NULLABLE" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "usage_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "billing_subject_id", "session_id"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_bigquery_table" "daily_customer_usage" {
  count      = local.bigquery_usage_enabled ? 1 : 0
  project    = var.project_id
  dataset_id = google_bigquery_dataset.usage[0].dataset_id
  table_id   = "daily_customer_usage"
  description = "Daily customer/model aggregates materialized in BigQuery for provider-cost reconciliation and allocation."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "usage_day", type = "DATE", mode = "REQUIRED" },
    { name = "billing_subject_id", type = "STRING", mode = "REQUIRED" },
    { name = "owner_uid", type = "STRING", mode = "NULLABLE" },
    { name = "model", type = "STRING", mode = "REQUIRED" },
    { name = "pricing_version", type = "STRING", mode = "NULLABLE" },
    { name = "turn_count", type = "INT64", mode = "REQUIRED" },
    { name = "estimated_cost_usd_nanos", type = "INT64", mode = "REQUIRED" },
    { name = "input_uncached_tokens", type = "INT64", mode = "REQUIRED" },
    { name = "input_cached_tokens", type = "INT64", mode = "REQUIRED" },
    { name = "input_cache_write_tokens", type = "INT64", mode = "REQUIRED" },
    { name = "output_tokens", type = "INT64", mode = "REQUIRED" },
    { name = "provisional_input_uncached_nanos", type = "INT64", mode = "REQUIRED" },
    { name = "provisional_input_cached_nanos", type = "INT64", mode = "REQUIRED" },
    { name = "provisional_cache_write_nanos", type = "INT64", mode = "REQUIRED" },
    { name = "provisional_output_nanos", type = "INT64", mode = "REQUIRED" },
    { name = "ledger_turn_count", type = "INT64", mode = "REQUIRED" },
    { name = "reservation_turn_count", type = "INT64", mode = "REQUIRED" },
    { name = "web_search_calls", type = "INT64", mode = "REQUIRED" },
    { name = "model_usage_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "resource_usage_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "wallet_identity_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "settlement_ready", type = "BOOL", mode = "REQUIRED" },
    { name = "provisional_components_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "refreshed_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "usage_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "billing_subject_id", "model"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_bigquery_table" "daily_session_usage" {
  count      = local.bigquery_usage_enabled ? 1 : 0
  project    = var.project_id
  dataset_id = google_bigquery_dataset.usage[0].dataset_id
  table_id   = "daily_session_usage"
  description = "Per-session daily activity and provider root-turn timing evidence; timing is an activity proxy, not container runtime."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "usage_day", type = "DATE", mode = "REQUIRED" },
    { name = "session_id", type = "STRING", mode = "REQUIRED" },
    { name = "billing_subject_id", type = "STRING", mode = "NULLABLE" },
    { name = "owner_uid", type = "STRING", mode = "NULLABLE" },
    { name = "environment_type", type = "STRING", mode = "NULLABLE" },
    { name = "container_size", type = "STRING", mode = "NULLABLE" },
    { name = "turn_count", type = "INT64", mode = "REQUIRED" },
    { name = "root_turn_duration_ms", type = "INT64", mode = "REQUIRED" },
    { name = "duration_attribution_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "session_attribution_complete", type = "BOOL", mode = "REQUIRED" },
    { name = "refreshed_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "usage_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "billing_subject_id", "session_id"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_bigquery_table" "provider_cost_rows" {
  count       = local.bigquery_usage_enabled ? 1 : 0
  project     = var.project_id
  dataset_id  = google_bigquery_dataset.usage[0].dataset_id
  table_id    = "provider_cost_rows"
  description = "Versioned OpenAI Costs API rows with original quantity and unit preserved."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "cost_day", type = "DATE", mode = "REQUIRED" },
    { name = "row_index", type = "INT64", mode = "REQUIRED" },
    { name = "row_fingerprint", type = "STRING", mode = "REQUIRED" },
    { name = "reconciled_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "api_source", type = "STRING", mode = "NULLABLE" },
    { name = "line_item", type = "STRING", mode = "NULLABLE" },
    { name = "amount_usd", type = "NUMERIC", mode = "REQUIRED" },
    { name = "provider_quantity", type = "NUMERIC", mode = "NULLABLE" },
    { name = "provider_quantity_unit", type = "STRING", mode = "NULLABLE" },
    { name = "semantic_quantity_unit", type = "STRING", mode = "NULLABLE" },
    { name = "semantic_quantity_unit_source", type = "STRING", mode = "NULLABLE" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "cost_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "api_source", "row_index"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_bigquery_table" "billing_reservation_facts" {
  count       = local.bigquery_usage_enabled ? 1 : 0
  project     = var.project_id
  dataset_id  = google_bigquery_dataset.usage[0].dataset_id
  table_id    = "billing_reservation_facts"
  description = "Revisioned snapshots of reservation settlement and provisional model-cost evidence, used to gate daily true-ups."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "usage_day", type = "DATE", mode = "REQUIRED" },
    { name = "reservation_id", type = "STRING", mode = "REQUIRED" },
    { name = "snapshot_fingerprint", type = "STRING", mode = "REQUIRED" },
    { name = "captured_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "billing_subject_id", type = "STRING", mode = "NULLABLE" },
    { name = "owner_uid", type = "STRING", mode = "NULLABLE" },
    { name = "status", type = "STRING", mode = "NULLABLE" },
    { name = "usage_reconciliation_status", type = "STRING", mode = "NULLABLE" },
    { name = "billing_assessed_cost_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "estimated_cost_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "billing_model", type = "STRING", mode = "NULLABLE" },
    { name = "input_uncached_weight_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "input_cached_weight_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "cache_write_weight_nanos", type = "INT64", mode = "NULLABLE" },
    { name = "output_weight_nanos", type = "INT64", mode = "NULLABLE" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "usage_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "billing_subject_id", "reservation_id"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_bigquery_table" "session_activity_facts" {
  count       = local.bigquery_usage_enabled ? 1 : 0
  project     = var.project_id
  dataset_id  = google_bigquery_dataset.usage[0].dataset_id
  table_id    = "session_activity_facts"
  description = "Daily session creation/activity snapshots; root-turn elapsed time remains the explicit duration proxy for hosted-container allocation."

  schema = jsonencode([
    { name = "project_id", type = "STRING", mode = "REQUIRED" },
    { name = "usage_day", type = "DATE", mode = "REQUIRED" },
    { name = "session_id", type = "STRING", mode = "REQUIRED" },
    { name = "snapshot_fingerprint", type = "STRING", mode = "REQUIRED" },
    { name = "captured_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "billing_subject_id", type = "STRING", mode = "NULLABLE" },
    { name = "owner_uid", type = "STRING", mode = "NULLABLE" },
    { name = "environment_type", type = "STRING", mode = "NULLABLE" },
    { name = "container_size", type = "STRING", mode = "NULLABLE" },
    { name = "session_created_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "activity_basis", type = "STRING", mode = "REQUIRED" }
  ])

  time_partitioning {
    type  = "DAY"
    field = "usage_day"
  }
  require_partition_filter = true
  clustering               = ["project_id", "billing_subject_id", "session_id"]
  deletion_protection      = var.deployment_environment == "production"
}

resource "google_firestore_index" "bigquery_usage_outbox_pending" {
  count       = local.bigquery_usage_enabled ? 1 : 0
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_bigquery_usage_outbox_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "shard_id"
    order      = "ASCENDING"
  }
  fields {
    field_path = "status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "next_attempt_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "bigquery_usage_outbox_day_status" {
  count       = local.bigquery_usage_enabled ? 1 : 0
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_bigquery_usage_outbox_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "usage_day"
    order      = "ASCENDING"
  }
  fields {
    field_path = "status"
    order      = "ASCENDING"
  }
}
