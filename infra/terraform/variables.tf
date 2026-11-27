variable "project_id" {
  description = "Google Cloud project ID."
  type        = string
  default     = "ceo-dev123"
}

variable "region" {
  description = "Primary deployment region."
  type        = string
  default     = "us-central1"
}

variable "gateway_service_name" {
  description = "Cloud Run service name for the public agent gateway."
  type        = string
  default     = "openai-middleware-gateway"
}

variable "worker_service_name" {
  description = "Cloud Run service name for the persistence worker."
  type        = string
  default     = "openai-middleware-persistence-worker"
}

variable "gateway_image" {
  description = "Container image URI for the gateway service."
  type        = string
}

variable "worker_image" {
  description = "Container image URI for the persistence worker."
  type        = string
}

variable "gateway_service_account_name" {
  description = "Service account name for the gateway service."
  type        = string
  default     = "openai-middleware-gateway-sa"
}

variable "worker_service_account_name" {
  description = "Service account name for the worker service."
  type        = string
  default     = "openai-middleware-worker-sa"
}

variable "eventarc_service_account_name" {
  description = "Service account name for the Eventarc trigger."
  type        = string
  default     = "openai-middleware-eventarc-sa"
}

variable "billing_reconciler_service_account_name" {
  description = "Service account name for the Cloud Scheduler billing reconciler."
  type        = string
  default     = "openai-middleware-reconciler-sa"
}


variable "pubsub_topic_name" {
  description = "Topic for completed turn events."
  type        = string
  default     = "openai-middleware-turn-events"
}

variable "pubsub_publish_timeout_seconds" {
  description = "Pub/Sub publish timeout for the gateway."
  type        = number
  default     = 30
}

variable "require_firebase_auth" {
  description = "Whether the gateway requires Firebase bearer tokens."
  type        = bool
  default     = true
}

variable "allowed_origins" {
  description = "Allowed CORS origins for the public gateway."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for origin in var.allowed_origins : trimspace(origin) != "*"
    ])
    error_message = "Wildcard CORS origins are not allowed. Provide explicit web origins instead."
  }
}

variable "agent_registry_path" {
  description = "Absolute path inside the container to the production agent registry."
  type        = string
  default     = "/app/config/agents.prod.yaml"
}

variable "gateway_log_level" {
  description = "Gateway application log level."
  type        = string
  default     = "INFO"
}

variable "gateway_stream_debug" {
  description = "Whether to emit one-shot upstream stream diagnostics from the gateway."
  type        = bool
  default     = false
}

variable "worker_log_level" {
  description = "Worker application log level."
  type        = string
  default     = "INFO"
}

variable "persist_full_usage_in_messages" {
  description = "Persist full raw provider usage reports in assistant transcript messages. Full usage remains in the billing ledger when this is false."
  type        = bool
  default     = false
}

variable "upstream_connect_timeout_seconds" {
  description = "Gateway connect timeout to the OpenAI Agents API."
  type        = number
  default     = 10
}

variable "upstream_read_timeout_seconds" {
  description = "Maximum idle time between upstream stream chunks. This is not a total-turn deadline; use upstream_total_timeout_seconds for the absolute wall-clock limit."
  type        = number
  default     = 570
}

variable "upstream_total_timeout_seconds" {
  description = "Absolute wall-clock limit for an upstream agent turn, measured from gateway request start. The 570s default is 30s below the 600s Cloud Run request deadline; post-acceptance timeouts publish partial usage for worker reconciliation and retain the billing marker."
  type        = number
  default     = 570
}

# The Cloud Shell deployment script namespaces template-default operational
# collections by FIRESTORE_NAMESPACE. Shared billing collections keep their
# configured values so middleware stacks can point at the same Central Billing
# records. A deliberately customized collection name is honored as supplied.
variable "firestore_threads_collection" {
  description = "Top-level Firestore collection for chat threads. Cloud Shell honors custom values; template defaults become stack-scoped."
  type        = string
  default     = "agent_threads_v1"
}

variable "firestore_session_turn_claims_collection" {
  description = "Top-level Firestore collection for cross-instance, per-OpenAI-session request claims."
  type        = string
  default     = "session_turn_claims_v1"
}

variable "firestore_messages_subcollection" {
  description = "Subcollection name for messages under each thread document."
  type        = string
  default     = "messages_v1"
}


variable "firestore_idempotency_collection" {
  description = "Top-level Firestore collection for processed event ids."
  type        = string
  default     = "processed_events_v1"
}

variable "firestore_billing_ledger_collection" {
  description = "Top-level immutable Firestore collection for completed-turn billing ledgers."
  type        = string
  default     = "agent_billing_ledger_v1"
}

variable "firestore_customer_wallets_collection" {
  description = "Top-level Firestore collection for server-owned prepaid customer wallets (must retain an underscore suffix per firestore.rules)."
  type        = string
  default     = "customer_wallets_billingv4"
}

variable "firestore_billing_reservations_collection" {
  description = "Top-level Firestore collection for per-turn billing authorization and reconciliation markers."
  type        = string
  default     = "billing_reservations_v1"
}

variable "firestore_openai_costs_collection" {
  description = "Stack-scoped collection for daily OpenAI Costs API aggregates, allocations, and variance evidence."
  type        = string
  default     = "openai_provider_costs_v1"
}

variable "firestore_openai_cost_allocations_collection" {
  description = "Backend-only, stack-scoped collection for idempotent per-customer daily OpenAI cost allocation state. Cloud Shell namespaces this unchanged template default."
  type        = string
  default     = "openai_cost_allocations_v1"
}

variable "firestore_openai_cost_review_cases_collection" {
  description = "Backend-only, stack-scoped durable queue of unresolved OpenAI provider-cost allocation cases and their audit actions. Cloud Shell namespaces this unchanged template default."
  type        = string
  default     = "openai_cost_review_cases_v1"
}

variable "firestore_openai_cost_adjustment_work_collection" {
  description = "Backend-only, stack-scoped durable, sharded queue of materialized daily customer OpenAI cost adjustments. Cloud Shell namespaces this unchanged template default."
  type        = string
  default     = "openai_cost_adjustment_work_v1"
}

variable "firestore_bigquery_usage_outbox_collection" {
  description = "Durable worker-owned outbox for exporting versioned OpenAI turn usage facts to BigQuery."
  type        = string
  default     = "bigquery_usage_outbox_v1"
}

variable "openai_cost_aggregation_mode" {
  description = "Usage aggregation backend: firestore keeps daily allocations in the worker; bigquery runs the authoritative allocation queries in BigQuery and streams customer results into Firestore wallet work; bigquery_shadow exports and compares only."
  type        = string
  default     = "bigquery"
  validation {
    condition     = contains(["firestore", "bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode)
    error_message = "openai_cost_aggregation_mode must be firestore, bigquery_shadow, or bigquery."
  }
}

variable "bigquery_usage_dataset_id" {
  description = "BigQuery dataset ID for middleware usage facts and daily aggregates."
  type        = string
  default     = "openai_usage_v1"
  validation {
    # Keep the character check unbounded: Terraform's RE2 engine rejects
    # bounded repetitions above 1000, while BigQuery permits IDs up to 1024.
    condition = (
      can(regex("^[A-Za-z0-9_]+$", var.bigquery_usage_dataset_id)) &&
      length(var.bigquery_usage_dataset_id) <= 1024
    )
    error_message = "bigquery_usage_dataset_id must be 1-1024 characters and contain only letters, digits, and underscores."
  }
}

variable "bigquery_usage_location" {
  description = "BigQuery dataset location. Keep this in a region compatible with your project and data residency requirements."
  type        = string
  default     = "US"
  validation {
    condition     = can(regex("^[A-Za-z0-9-]+$", var.bigquery_usage_location))
    error_message = "bigquery_usage_location may contain only letters, digits, and hyphens."
  }
}

variable "bigquery_usage_export_batch_size" {
  description = "Maximum number of durable usage outbox rows exported by one billing reconciliation shard invocation."
  type        = number
  default     = 200
  validation {
    condition     = var.bigquery_usage_export_batch_size >= 1 && var.bigquery_usage_export_batch_size <= 1000 && var.bigquery_usage_export_batch_size == floor(var.bigquery_usage_export_batch_size)
    error_message = "bigquery_usage_export_batch_size must be a whole number from 1 through 1000."
  }
}

variable "openai_cost_adjustment_shard_count" {
  description = "Number of stable customer/day allocation shards and one-minute Cloud Scheduler drain jobs."
  type        = number
  default     = 32
  validation {
    condition     = var.openai_cost_adjustment_shard_count >= 1 && var.openai_cost_adjustment_shard_count <= 128 && var.openai_cost_adjustment_shard_count == floor(var.openai_cost_adjustment_shard_count)
    error_message = "openai_cost_adjustment_shard_count must be a whole number from 1 through 128."
  }
}

variable "openai_cost_adjustment_batch_size" {
  description = "Maximum customer/day allocation work items claimed by each shard invocation."
  type        = number
  default     = 100
  validation {
    condition     = var.openai_cost_adjustment_batch_size >= 1 && var.openai_cost_adjustment_batch_size <= 500 && var.openai_cost_adjustment_batch_size == floor(var.openai_cost_adjustment_batch_size)
    error_message = "openai_cost_adjustment_batch_size must be a whole number from 1 through 500."
  }
}

variable "openai_cost_adjustment_concurrency" {
  description = "Maximum wallet adjustment transactions run concurrently within one allocation shard invocation."
  type        = number
  default     = 8
  validation {
    condition     = var.openai_cost_adjustment_concurrency >= 1 && var.openai_cost_adjustment_concurrency <= 32 && var.openai_cost_adjustment_concurrency == floor(var.openai_cost_adjustment_concurrency)
    error_message = "openai_cost_adjustment_concurrency must be a whole number from 1 through 32."
  }
}

variable "openai_cost_adjustment_schedule" {
  description = "UTC Cloud Scheduler cron expression for continuously draining OpenAI customer-adjustment shards."
  type        = string
  default     = "*/10 * * * *"
  validation {
    condition = can(regex(
      "^[-A-Za-z0-9*/?,]+([[:space:]]+[-A-Za-z0-9*/?,]+){4}$",
      trimspace(var.openai_cost_adjustment_schedule)
    ))
    error_message = "openai_cost_adjustment_schedule must be a five-field Cloud Scheduler cron expression."
  }
}

variable "firestore_wallet_transactions_collection" {
  description = "Top-level immutable Firestore collection for customer wallet transactions (must retain an underscore suffix per firestore.rules)."
  type        = string
  default     = "wallet_transactions_billingv4"
}

variable "firestore_customer_billing_periods_collection" {
  description = "Top-level Firestore collection for customer monthly billing aggregates (must retain an underscore suffix per firestore.rules)."
  type        = string
  default     = "customer_billing_periods_billingv4"
}

variable "billing_enforcement_enabled" {
  description = "Whether the gateway must verify a minimum prepaid wallet balance before every agent request."
  type        = bool
  default     = true
}

variable "billing_minimum_balance_nanos" {
  description = "Minimum available USD wallet balance required before a request; 50000000 is USD 0.05. This is an eligibility threshold only and does not reserve or deduct funds."
  type        = number
  default     = 50000000

  validation {
    condition     = var.billing_minimum_balance_nanos > 0
    error_message = "billing_minimum_balance_nanos must be greater than zero."
  }
}

variable "monthly_service_fee_nanos" {
  description = "Monthly service fee recorded for each customer billing period; 5000000000 is USD 5.00."
  type        = number
  default     = 5000000000
}

variable "billing_reconciliation_batch_size" {
  description = "Maximum due turn and batch entries processed by one billing reconciliation shard invocation."
  type        = number
  default     = 100

  validation {
    condition     = var.billing_reconciliation_batch_size >= 1 && var.billing_reconciliation_batch_size <= 500 && var.billing_reconciliation_batch_size == floor(var.billing_reconciliation_batch_size)
    error_message = "billing_reconciliation_batch_size must be a whole number from 1 through 500."
  }
}

variable "billing_reconciliation_shard_count" {
  description = "Stable count of turn-ID shards used by gateway claims and scheduled settlement workers. Do not reduce after records have been written."
  type        = number
  default     = 32

  validation {
    condition     = var.billing_reconciliation_shard_count >= 1 && var.billing_reconciliation_shard_count <= 128 && var.billing_reconciliation_shard_count == floor(var.billing_reconciliation_shard_count)
    error_message = "billing_reconciliation_shard_count must be a whole number from 1 through 128."
  }
}

variable "billing_usage_reconciliation_lookup_batch_size" {
  description = "Maximum provider-usage lookups submitted by one reconciliation run."
  type        = number
  default     = 32

  validation {
    condition     = var.billing_usage_reconciliation_lookup_batch_size > 0 && var.billing_usage_reconciliation_lookup_batch_size <= 100
    error_message = "billing_usage_reconciliation_lookup_batch_size must be between 1 and 100."
  }
}

variable "billing_usage_reconciliation_concurrency" {
  description = "Maximum concurrent read-only provider-usage lookups per reconciliation run."
  type        = number
  default     = 8

  validation {
    condition     = var.billing_usage_reconciliation_concurrency >= 1 && var.billing_usage_reconciliation_concurrency <= 32 && var.billing_usage_reconciliation_concurrency == floor(var.billing_usage_reconciliation_concurrency)
    error_message = "billing_usage_reconciliation_concurrency must be a whole number from 1 through 32."
  }
}

variable "billing_usage_reconciliation_initial_backoff_seconds" {
  description = "Initial delay between post-response OpenAI usage recovery attempts."
  type        = number
  default     = 300

  validation {
    condition     = var.billing_usage_reconciliation_initial_backoff_seconds > 0
    error_message = "The usage reconciliation initial backoff must be greater than zero."
  }
}

variable "billing_usage_reconciliation_max_backoff_seconds" {
  description = "Maximum delay between post-response OpenAI usage recovery attempts."
  type        = number
  default     = 21600

  validation {
    condition     = var.billing_usage_reconciliation_max_backoff_seconds >= var.billing_usage_reconciliation_initial_backoff_seconds
    error_message = "The maximum usage reconciliation backoff must be at least the initial backoff."
  }
}

variable "billing_usage_reconciliation_retention_seconds" {
  description = "Maximum time to automatically look up missing OpenAI usage before requiring manual billing review."
  type        = number
  default     = 604800

  validation {
    condition     = var.billing_usage_reconciliation_retention_seconds > 0
    error_message = "The usage reconciliation retention window must be greater than zero."
  }
}

variable "billing_reconciliation_schedule" {
  description = "Five-field UTC cron schedule for each billing reconciliation shard."
  type        = string
  default     = "/10 * * * *"

  validation {
    condition = can(regex(
      "^[-A-Za-z0-9*/?,]+([[:space:]]+[-A-Za-z0-9*/?,]+){4}$",
      trimspace(var.billing_reconciliation_schedule)
    ))
    error_message = "billing_reconciliation_schedule must be a five-field Cloud Scheduler cron expression, for example \"*/5 * * * *\"."
  }
}

variable "billing_reconciliation_enabled" {
  description = "Whether Terraform should schedule usage recovery and billing reconciliation on the worker service. Required when prepaid billing enforcement is enabled."
  type        = bool
  default     = true
}

variable "billing_batch_settlement_enabled" {
  description = "Whether priced turns are grouped into wallet debits instead of being debited individually."
  type        = bool
  default     = true
}

variable "billing_batch_max_age_seconds" {
  description = "Maximum age of a pending priced-turn batch before it is considered due; the default is five minutes."
  type        = number
  default     = 300
  validation {
    condition     = var.billing_batch_max_age_seconds > 0
    error_message = "billing_batch_max_age_seconds must be greater than zero."
  }
}

variable "billing_batch_session_idle_seconds" {
  description = "Idle time after the latest completed session turn before closing its pending usage batch."
  type        = number
  default     = 300
  validation {
    condition     = var.billing_batch_session_idle_seconds > 0
    error_message = "billing_batch_session_idle_seconds must be greater than zero."
  }
}

variable "billing_batch_max_turns" {
  description = "Close a session batch after this many priced turns, even before its age limit."
  type        = number
  default     = 20
  validation {
    condition     = var.billing_batch_max_turns > 0 && var.billing_batch_max_turns <= 100
    error_message = "billing_batch_max_turns must be between 1 and 100."
  }
}

variable "billing_batch_max_exposure_nanos" {
  description = "Close a session batch when provisional token-rate charges reach this USD-nanos exposure; 1000000000 is USD 1.00."
  type        = number
  default     = 1000000000
  validation {
    condition     = var.billing_batch_max_exposure_nanos > 0
    error_message = "billing_batch_max_exposure_nanos must be greater than zero."
  }
}

variable "billing_contention_diagnostics_enabled" {
  description = "Emit per-transaction latency and retry diagnostics for wallet batch operations; enable temporarily in isolated staging because this logs one event per operation."
  type        = bool
  default     = false
}

variable "openai_cost_reconciliation_enabled" {
  description = "Whether to run a daily import of OpenAI Costs API aggregates. Requires a dedicated OpenAI project ID."
  type        = bool
  default     = false
}

variable "openai_cost_allocation_enabled" {
  description = "Whether to allocate daily OpenAI project costs to customer wallets. BigQuery mode records policy version openai-provider-cost-allocation-bigquery-v1; Firestore mode records openai-provider-cost-allocation-v11-root-turn-duration-proxy. Both use auditable per-session container duration evidence, per-component true-ups, and keep unresolved categories isolated for review."
  type        = bool
  default     = false
}

variable "openai_cost_project_exclusive" {
  description = "Operator attestation that the OpenAI project is used only by this middleware; required for customer wallet allocation because Costs API aggregates cannot identify dashboard or other application sessions."
  type        = bool
  default     = false
}

variable "openai_cost_reconciliation_schedule" {
  description = "Five-field UTC cron schedule for daily OpenAI provider cost import."
  type        = string
  default     = "17 2 * * *"
  validation {
    condition = can(regex(
      "^[-A-Za-z0-9*/?,]+([[:space:]]+[-A-Za-z0-9*/?,]+){4}$",
      trimspace(var.openai_cost_reconciliation_schedule)
    ))
    error_message = "openai_cost_reconciliation_schedule must be a five-field Cloud Scheduler cron expression, for example \"17 2 * * *\"."
  }
}

variable "openai_cost_reconciliation_lookback_days" {
  description = "Number of completed UTC daily buckets to re-fetch on each provider-cost reconciliation."
  type        = number
  default     = 7
  validation {
    condition     = var.openai_cost_reconciliation_lookback_days >= 1 && var.openai_cost_reconciliation_lookback_days <= 180
    error_message = "openai_cost_reconciliation_lookback_days must be between 1 and 180."
  }
}

variable "openai_cost_allocation_settlement_delay_hours" {
  description = "Minimum age of a completed UTC cost bucket before customer wallet true-ups are applied."
  type        = number
  default     = 24
  validation {
    condition = var.openai_cost_allocation_settlement_delay_hours >= 0 && var.openai_cost_allocation_settlement_delay_hours <= 168 && var.openai_cost_allocation_settlement_delay_hours == floor(var.openai_cost_allocation_settlement_delay_hours)
    error_message = "openai_cost_allocation_settlement_delay_hours must be a whole number from 0 through 168."
  }
}

variable "openai_cost_review_retry_window_days" {
  description = "Days after a UTC provider-cost bucket during which known late-data and transient allocation issues are retried automatically before escalation to manual review."
  type        = number
  default     = 7
  validation {
    condition     = var.openai_cost_review_retry_window_days >= 1 && var.openai_cost_review_retry_window_days <= 180 && var.openai_cost_review_retry_window_days == floor(var.openai_cost_review_retry_window_days)
    error_message = "openai_cost_review_retry_window_days must be a whole number from 1 through 180."
  }
}

variable "openai_project_id" {
  description = "OpenAI project API ID (proj_...), not its display name. Use a dedicated project for this middleware so project costs map to its customer traffic."
  type        = string
  default     = ""
  validation {
    condition     = var.openai_project_id == "" || can(regex("^proj_[A-Za-z0-9]+$", var.openai_project_id))
    error_message = "openai_project_id must be the OpenAI API project ID beginning with proj_, not the project display name."
  }
}

variable "openai_project_name" {
  description = "Optional human-readable OpenAI project name recorded for reconciliation evidence."
  type        = string
  default     = ""
}

variable "gateway_min_instances" {
  description = "Minimum number of warm gateway instances to minimize user cold-start latency."
  type        = number
  default     = 0
}


variable "gateway_max_instances" {
  description = "Maximum number of gateway instances."
  type        = number
  default     = 20
}

variable "gateway_concurrency" {
  description = "Maximum concurrent requests per gateway instance."
  type        = number
  default     = 16
}

variable "gateway_cpu" {
  description = "Gateway CPU limit."
  type        = string
  default     = "1"
}

variable "gateway_memory" {
  description = "Gateway memory limit."
  type        = string
  default     = "1Gi"
}

variable "gateway_timeout" {
  description = "Gateway request timeout."
  type        = string
  default     = "600s"
}

variable "openai_api_key_secret_id" {
  description = "Existing Secret Manager secret ID containing the OpenAI API key used by the gateway and post-response turn-usage recovery in the worker."
  type        = string
  default     = "openai-api-key"
}

variable "openai_api_key_secret_version" {
  description = "Pinned numeric version of the OpenAI API key Secret Manager secret."
  type        = string
  default     = "1"
}

variable "openai_admin_api_key_secret_id" {
  description = "Optional existing Secret Manager secret containing an OpenAI organization admin key for the Costs API. Worker-only; never grant this key to the gateway."
  type        = string
  default     = "openai-admin-api-key"
}

variable "openai_admin_api_key_secret_version" {
  description = "Pinned numeric version of the OpenAI organization admin API key secret."
  type        = string
  default     = "1"
}

variable "openai_session_spend_control_limit_cents" {
  description = "Optional best-effort OpenAI session spend_control limit in USD cents; zero leaves provider session limits disabled. This is not the customer billing ledger."
  type        = number
  default     = 0
  validation {
    condition     = var.openai_session_spend_control_limit_cents >= 0
    error_message = "openai_session_spend_control_limit_cents cannot be negative."
  }
}

variable "openai_hosted_container_size" {
  description = "OpenAI-hosted sandbox size for every managed-agent session. The default medium tier provides 4 GB of memory and is persisted for daily shared-cost allocation."
  type        = string
  default     = "medium"
  validation {
    condition     = contains(["small", "medium", "large"], lower(trimspace(var.openai_hosted_container_size)))
    error_message = "openai_hosted_container_size must be small, medium, or large."
  }
}

variable "cloud_run_execution_environment" {
  description = "Pinned Cloud Run execution environment for both services."
  type        = string
  default     = "EXECUTION_ENVIRONMENT_GEN2"
}

variable "cloud_run_request_based_billing" {
  description = "Whether Cloud Run CPU should be allocated only during requests."
  type        = bool
  default     = true
}

variable "worker_min_instances" {
  description = "Minimum number of worker instances."
  type        = number
  default     = 0
}

variable "worker_max_instances" {
  description = "Maximum number of worker instances."
  type        = number
  default     = 20
}

variable "worker_concurrency" {
  description = "Maximum concurrent requests per worker instance."
  type        = number
  default     = 8
}

variable "worker_cpu" {
  description = "Worker CPU limit."
  type        = string
  default     = "1"
}

variable "worker_memory" {
  description = "Worker memory limit."
  type        = string
  default     = "1Gi"
}

variable "worker_timeout" {
  description = "Worker request timeout; scheduled shard drains and daily cost reconciliation use the same deadline."
  type        = string
  default     = "900s"
}

variable "deployment_environment" {
  description = "Deployment stage used for production-only safety checks in the Cloud Shell deploy script."
  type        = string
  default     = "development"

  validation {
    condition     = contains(["development", "staging", "production"], var.deployment_environment)
    error_message = "deployment_environment must be development, staging, or production."
  }
}

variable "worker_require_eventarc_auth" {
  description = "Whether the worker verifies Eventarc and internal Cloud Scheduler OIDC tokens in application code."
  type        = bool
  default     = true
}

variable "worker_eventarc_allowed_service_account" {
  description = "Expected Eventarc service account email for worker push requests. Defaults to the Terraform-managed Eventarc service account when empty."
  type        = string
  default     = ""
}

variable "worker_eventarc_audience" {
  description = "Optional explicit OIDC audience override for worker push requests; when empty, derives https://<Host> from incoming Cloud Run requests."
  type        = string
  default     = ""
}

variable "worker_internal_allowed_service_accounts" {
  description = "Additional service account or operator emails permitted to call IAM-protected /internal/* worker routes when OIDC verification is enabled (in addition to billing_reconciler)."
  type        = list(string)
  default     = []
}

variable "alert_notification_channels" {
  description = "Cloud Monitoring notification channel resource names for alert policies."
  type        = list(string)
  default     = []
}

variable "gateway_p95_latency_threshold_ms" {
  description = "Gateway p95 latency threshold in milliseconds for launch alerting."
  type        = number
  default     = 8000
}
