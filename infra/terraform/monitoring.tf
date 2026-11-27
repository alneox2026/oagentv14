resource "google_logging_metric" "worker_retryable_failures" {
  name        = "${var.worker_service_name}_retryable_failures"
  description = "Counts retryable persistence, delete, OpenAI cost reconciliation, and BigQuery usage export/allocation failures emitted by the worker."
  filter      = <<-EOT

resource.type="cloud_run_revision"
resource.labels.service_name="${var.worker_service_name}"
(jsonPayload.event="worker_event_persist_retryable_failure" OR jsonPayload.event="worker_thread_delete_retryable_failure" OR jsonPayload.event="worker_billing_reconciliation_retryable_failure" OR jsonPayload.event="worker_openai_cost_reconciliation_retryable_failure" OR jsonPayload.event="worker_openai_cost_reconciliation_failed" OR jsonPayload.event="worker_openai_cost_review_retry_failed" OR jsonPayload.event="worker_openai_cost_review_action_persistence_failed" OR jsonPayload.event="worker_bigquery_usage_export_failure" OR jsonPayload.event="worker_bigquery_usage_export_partial_failure" OR jsonPayload.event="worker_bigquery_usage_shadow_reconciliation_failed")
EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "gateway_5xx" {
  display_name          = "${var.gateway_service_name} 5xx responses"
  combiner              = "OR"
  enabled               = true
  notification_channels = var.alert_notification_channels

  lifecycle {
    precondition {
      condition     = var.deployment_environment != "production" || length(var.alert_notification_channels) > 0
      error_message = "Production deployments must configure at least one Cloud Monitoring notification channel."
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The public gateway is returning 5xx responses. Check Cloud Run logs for `gateway_chat_failed`, `gateway_stream_failed`, or upstream agent failures before cutting over more traffic."
  }

  conditions {
    display_name = "Gateway 5xx count above zero"

    condition_threshold {
      filter          = <<-EOT
metric.type="run.googleapis.com/request_count"
resource.type="cloud_run_revision"
resource.label."service_name"="${var.gateway_service_name}"
metric.label."response_code_class"="5xx"
EOT
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  user_labels = {
    component = "gateway"
    service   = "${var.gateway_service_name}"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "gateway_latency" {
  display_name          = "${var.gateway_service_name} elevated p95 latency"
  combiner              = "OR"
  enabled               = true
  notification_channels = var.alert_notification_channels

  documentation {
    mime_type = "text/markdown"
    content   = "Gateway p95 request latency is above the launch threshold. Check logs before cutting over more traffic."
  }

  conditions {
    display_name = "Gateway p95 latency above threshold"

    condition_threshold {
      filter          = <<-EOT
metric.type="run.googleapis.com/request_latencies"
resource.type="cloud_run_revision"
resource.label."service_name"="${var.gateway_service_name}"
EOT
      comparison      = "COMPARISON_GT"
      threshold_value = var.gateway_p95_latency_threshold_ms
      duration        = "300s"

      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_PERCENTILE_95"
        cross_series_reducer = "REDUCE_MAX"
      }

      trigger {
        count = 1
      }
    }
  }

  user_labels = {
    component = "gateway"
    service   = "${var.gateway_service_name}"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "worker_retryable_failures" {
  display_name          = "${var.worker_service_name} retryable failures"
  combiner              = "OR"
  enabled               = true
  notification_channels = var.alert_notification_channels

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The worker reported retryable persistence, delete, OpenAI provider-cost reconciliation, or BigQuery usage export/allocation failures. Inspect worker logs, the OpenAI review queue, BigQuery permissions/job errors, and Cloud Scheduler history. Authoritative BigQuery failures keep the affected day from being charged until retry succeeds; shadow-mode failures do not change wallet charging."
  }

  conditions {
    display_name = "Worker retryable failure log entry detected"

    condition_matched_log {
      filter = <<-EOT
resource.type="cloud_run_revision"
resource.labels.service_name="${var.worker_service_name}"
(jsonPayload.event="worker_event_persist_retryable_failure" OR jsonPayload.event="worker_thread_delete_retryable_failure" OR jsonPayload.event="worker_billing_reconciliation_retryable_failure" OR jsonPayload.event="worker_openai_cost_reconciliation_retryable_failure" OR jsonPayload.event="worker_openai_cost_reconciliation_failed" OR jsonPayload.event="worker_openai_cost_review_retry_failed" OR jsonPayload.event="worker_openai_cost_review_action_persistence_failed" OR jsonPayload.event="worker_bigquery_usage_export_failure" OR jsonPayload.event="worker_bigquery_usage_export_partial_failure" OR jsonPayload.event="worker_bigquery_usage_shadow_reconciliation_failed")
EOT
    }
  }

  user_labels = {
    component = "worker"
    service   = "${var.worker_service_name}"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "openai_cost_review_cases" {
  count                 = var.openai_cost_allocation_enabled ? 1 : 0
  display_name          = "${var.worker_service_name} OpenAI cost cases need attention"
  combiner              = "OR"
  enabled               = true
  notification_channels = var.alert_notification_channels

  alert_strategy {
    notification_rate_limit {
      period = "3600s"
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The OpenAI provider-cost review queue contains retry-pending or manual-review cases. Inspect `${var.firestore_openai_cost_review_cases_collection}` and the linked daily document in `${var.firestore_openai_costs_collection}`. Unresolved amounts remain quarantined and are not charged."
  }

  conditions {
    display_name = "OpenAI provider-cost review cases are pending"

    condition_matched_log {
      filter = <<-EOT
resource.type="cloud_run_revision"
resource.labels.service_name="${var.worker_service_name}"
jsonPayload.event="worker_openai_cost_review_queue_status"
jsonPayload.has_alertable_cases=true
EOT
    }
  }

  user_labels = {
    component = "worker"
    service   = "${var.worker_service_name}"
  }

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "openai_cost_adjustment_backlog" {
  count                 = var.openai_cost_allocation_enabled ? 1 : 0
  display_name          = "${var.worker_service_name} OpenAI customer adjustment backlog"
  combiner              = "OR"
  enabled               = true
  notification_channels = var.alert_notification_channels

  alert_strategy {
    notification_rate_limit {
      period = "1800s"
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Materialized OpenAI customer/day allocation work remains pending or a shard failed. Inspect `${var.firestore_openai_cost_adjustment_work_collection}` and Cloud Scheduler executions. Wallet changes are idempotent; retryable items retain their materialized targets."
  }

  conditions {
    display_name = "OpenAI customer allocation shard failed"

    condition_matched_log {
      filter = <<-EOT
resource.type="cloud_run_revision"
resource.labels.service_name="${var.worker_service_name}"
(jsonPayload.event="worker_openai_cost_adjustment_shard_failure" OR (jsonPayload.event="worker_openai_cost_adjustment_shard_status" AND jsonPayload.failed_count>0))
EOT
    }
  }

  user_labels = {
    component = "worker"
    service   = "${var.worker_service_name}"
  }

  depends_on = [google_project_service.apis]
}
