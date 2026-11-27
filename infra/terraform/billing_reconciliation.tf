resource "google_cloud_scheduler_job" "billing_reconciliation" {
  count = var.billing_reconciliation_enabled ? var.billing_reconciliation_shard_count : 0

  name             = "${var.worker_service_name}-billing-reconcile-${format("%03d", count.index)}"
  description      = "Processes one stable shard of due turn settlements, provider-usage recovery, and expired session claims."
  region           = var.region
  schedule         = var.billing_reconciliation_schedule
  time_zone        = "UTC"
  attempt_deadline = var.worker_timeout

  retry_config {
    retry_count = 3
  }

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.worker.uri}/internal/billing/reconcile"
    body        = base64encode(jsonencode({ shard_id = count.index }))

    headers = {
      "Content-Type" = "application/json"
    }

    oidc_token {
      service_account_email = google_service_account.billing_reconciler.email
      audience              = google_cloud_run_v2_service.worker.uri
    }
  }

  depends_on = [
    google_project_service.apis,
    google_cloud_run_v2_service.worker,
    google_cloud_run_v2_service_iam_member.worker_billing_reconciler_invoker,
    google_firestore_index.billing_reservations_status_expires_at,
    google_firestore_index.billing_reservations_late_reconciliation,
    google_firestore_index.billing_reservations_usage_deadline,
    google_firestore_index.billing_reservations_completed_settlement_retry,
    google_firestore_index.billing_reservations_shard_status_expires_at,
    google_firestore_index.billing_reservations_shard_usage_retry,
    google_firestore_index.billing_reservations_shard_usage_deadline,
    google_firestore_index.billing_reservations_shard_settlement_retry,
    google_firestore_index.billing_reservations_shard_batch_retry,
    google_firestore_index.session_turn_claims_shard_lease,
  ]
}

resource "google_cloud_scheduler_job" "openai_cost_reconciliation" {
  # Include the invalid allocation-only case so its precondition blocks a
  # direct Terraform plan as well as the Cloud Shell deployment script.
  count = var.openai_cost_reconciliation_enabled || var.openai_cost_allocation_enabled ? 1 : 0

  name             = "${var.worker_service_name}-openai-cost-reconciliation"
  description      = "Imports daily OpenAI project costs, allocates them to customer usage, and applies idempotent wallet true-ups."
  region           = var.region
  schedule         = var.openai_cost_reconciliation_schedule
  time_zone        = "UTC"
  attempt_deadline = var.worker_timeout

  lifecycle {
    precondition {
      condition     = trimspace(var.openai_admin_api_key_secret_id) != ""
      error_message = "Set openai_admin_api_key_secret_id to an existing organization admin key secret before enabling daily cost reconciliation."
    }
    precondition {
      condition     = can(regex("^proj_[A-Za-z0-9]+$", var.openai_project_id))
      error_message = "Set openai_project_id to the dedicated OpenAI API project ID (proj_...), not its display name, before enabling daily cost reconciliation."
    }
    precondition {
      condition     = !var.openai_cost_allocation_enabled || var.openai_cost_reconciliation_enabled
      error_message = "Enable openai_cost_reconciliation_enabled when openai_cost_allocation_enabled is true."
    }
    precondition {
      condition     = !var.openai_cost_allocation_enabled || var.openai_cost_project_exclusive
      error_message = "Set openai_cost_project_exclusive = true only for an OpenAI project reserved exclusively for middleware sessions before enabling customer wallet allocation."
    }
    precondition {
      condition = (
        !var.openai_cost_allocation_enabled ||
        var.openai_cost_review_retry_window_days <= var.openai_cost_reconciliation_lookback_days
      )
      error_message = "openai_cost_review_retry_window_days must not exceed openai_cost_reconciliation_lookback_days so automatic retries can fetch the provider bucket until escalation."
    }
  }

  retry_config {
    retry_count = 3
  }

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.worker.uri}/internal/billing/reconcile-openai-costs"
    body        = base64encode("{}")

    headers = {
      "Content-Type" = "application/json"
    }

    oidc_token {
      service_account_email = google_service_account.billing_reconciler.email
      audience              = google_cloud_run_v2_service.worker.uri
    }
  }

  depends_on = [
    google_project_service.apis,
    google_cloud_run_v2_service.worker,
    google_cloud_run_v2_service_iam_member.worker_billing_reconciler_invoker,
    google_secret_manager_secret_iam_member.worker_openai_admin_api_key_accessor,
    google_firestore_index.openai_cost_review_retry_due,
  ]
}

resource "google_firestore_index" "openai_cost_review_retry_due" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_openai_cost_review_cases_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "automatic_retry_until"
    order      = "ASCENDING"
  }
}

resource "google_cloud_scheduler_job" "openai_cost_adjustment_shard" {
  count = var.openai_cost_allocation_enabled ? var.openai_cost_adjustment_shard_count : 0

  name             = "${var.worker_service_name}-openai-adjust-${format("%03d", count.index)}"
  description      = "Drains one bounded, idempotent shard of materialized daily OpenAI customer adjustments."
  region           = var.region
  schedule         = var.openai_cost_adjustment_schedule
  time_zone        = "UTC"
  attempt_deadline = var.worker_timeout

  retry_config {
    retry_count = 3
  }

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.worker.uri}/internal/billing/openai-cost-adjustments/drain"
    body        = base64encode(jsonencode({ shard_id = count.index }))

    headers = {
      "Content-Type" = "application/json"
    }

    oidc_token {
      service_account_email = google_service_account.billing_reconciler.email
      audience              = google_cloud_run_v2_service.worker.uri
    }
  }

  depends_on = [
    google_project_service.apis,
    google_cloud_run_v2_service.worker,
    google_cloud_run_v2_service_iam_member.worker_billing_reconciler_invoker,
    google_firestore_index.openai_cost_adjustment_pending,
    google_firestore_index.openai_cost_adjustment_expired_lease,
  ]
}

resource "google_firestore_index" "openai_cost_adjustment_pending" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_openai_cost_adjustment_work_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "record_type"
    order      = "ASCENDING"
  }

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

resource "google_firestore_index" "openai_cost_adjustment_expired_lease" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_openai_cost_adjustment_work_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "record_type"
    order      = "ASCENDING"
  }

  fields {
    field_path = "shard_id"
    order      = "ASCENDING"
  }

  fields {
    field_path = "status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "lease_expires_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_status_expires_at" {
  project    = var.project_id
  database   = "(default)"
  collection = var.firestore_billing_reservations_collection

  fields {
    field_path = "status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "expires_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_late_reconciliation" {
  project    = var.project_id
  database   = "(default)"
  collection = var.firestore_billing_reservations_collection

  fields {
    field_path = "usage_reconciliation_status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "usage_reconciliation_next_attempt_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_usage_deadline" {
  project    = var.project_id
  database   = "(default)"
  collection = var.firestore_billing_reservations_collection

  fields {
    field_path = "usage_reconciliation_status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "usage_reconciliation_deadline_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_completed_settlement_retry" {
  project    = var.project_id
  database   = "(default)"
  collection = var.firestore_billing_reservations_collection

  fields {
    field_path = "status"
    order      = "ASCENDING"
  }

  fields {
    field_path = "billing_settlement_next_attempt_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_shard_status_expires_at" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_billing_reservations_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "expires_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_shard_usage_retry" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_billing_reservations_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "usage_reconciliation_status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "usage_reconciliation_next_attempt_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_shard_usage_deadline" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_billing_reservations_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "usage_reconciliation_status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "usage_reconciliation_deadline_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_shard_settlement_retry" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_billing_reservations_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "billing_settlement_next_attempt_at"
    order      = "ASCENDING"
  }
}


resource "google_firestore_index" "session_turn_claims_shard_lease" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_session_turn_claims_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "lease_expires_at"
    order      = "ASCENDING"
  }
}

resource "google_firestore_index" "billing_reservations_shard_batch_retry" {
  project     = var.project_id
  database    = "(default)"
  collection  = var.firestore_billing_reservations_collection
  query_scope = "COLLECTION"

  fields {
    field_path = "reconciliation_shard"
    order      = "ASCENDING"
  }
  fields {
    field_path = "status"
    order      = "ASCENDING"
  }
  fields {
    field_path = "billing_batch_next_attempt_at"
    order      = "ASCENDING"
  }
}
