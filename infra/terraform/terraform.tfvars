# For a normal deployment, use scripts/cloudshell_build_middleware.sh and
# scripts/cloudshell_deploy_middleware.sh instead of this manual example.
# Those scripts derive stack-specific images, resource names, state, and
# runtime collections. Shared billing collection names come from Terraform
# configuration (variables.tf defaults or terraform.tfvars).
project_id      = "ceo-dev123"
region          = "us-central1"
gateway_image   = "us-central1-docker.pkg.dev/ceo-dev123/ceosystem/YOUR_STACK-gateway:YOUR_TAG"
worker_image    = "us-central1-docker.pkg.dev/ceo-dev123/ceosystem/YOUR_STACK-persistence-worker:YOUR_TAG"

gateway_service_name                    = "oagentv14gateway"
worker_service_name                     = "oagentv14worker"
gateway_service_account_name            = "oagentv14gatewaysa"
worker_service_account_name             = "oagentv14workersa"
eventarc_service_account_name           = "oagentv14eventarcsa"
billing_reconciler_service_account_name = "oagentv14reconcilersa"
pubsub_topic_name                       = "oagentv14turnevents"
allowed_origins                         = ["https://ceoappdev.flutterflow.app"]
gateway_stream_debug                    = false

# OpenAI API key for saved Agents API agents and post-response usage recovery.
# Grant the key Agents API read/write and Responses inference permissions.
# Create the secret if needed, then enter the key at a hidden prompt (do not put
# it in terraform.tfvars or as a command argument):
#   gcloud secrets create openai-api-key --replication-policy=automatic
#   read -s -p "OpenAI API key: " OPENAI_API_KEY
#   printf '%s' "$OPENAI_API_KEY" | gcloud secrets versions add openai-api-key --data-file=-
#   unset OPENAI_API_KEY
openai_api_key_secret_id      = "openai-api-key"
openai_api_key_secret_version = "1"

# Optional supplemental provider-side per-session spend cap (USD cents). This
# is best-effort and is not the per-customer billing source of truth.
openai_session_spend_control_limit_cents = 0

# Each new session uses an OpenAI-hosted sandbox so code execution remains
# available. Supported sizes are small (1 GB), medium (4 GB), and large (16 GB).
# The default medium tier is also stored with session ownership for the
# policy-based daily allocation of aggregate hosted-container charges.
openai_hosted_container_size = "medium"

# Daily OpenAI actual-cost import requires a separate organization admin key.
# Create an existing Secret Manager secret named below and add the admin key as
# a secret version before enabling the job. Keep this key worker-only.
#   gcloud secrets create openai-admin-api-key --replication-policy=automatic
#   read -s -p "OpenAI admin API key: " OPENAI_ADMIN_API_KEY
#   printf '%s' "$OPENAI_ADMIN_API_KEY" | gcloud secrets versions add openai-admin-api-key --data-file=-
#   unset OPENAI_ADMIN_API_KEY
openai_admin_api_key_secret_id      = "openai-admin-api-key"
openai_admin_api_key_secret_version = "1"
openai_cost_reconciliation_enabled  = true
openai_cost_allocation_enabled      = true
openai_cost_aggregation_mode         = "bigquery" # BigQuery computes allocations; Firestore stores durable work and wallet state. Use "firestore" to keep allocation in the worker.
bigquery_usage_dataset_id            = "openai_usage_oagentv14"
bigquery_usage_location              = "US"
bigquery_usage_export_batch_size     = 200
firestore_bigquery_usage_outbox_collection = "bigquery_usage_oagentv14"
openai_cost_project_exclusive       = true # Use this project only for middleware-created agent sessions.
openai_cost_reconciliation_schedule = "17 2 * * *"
openai_cost_reconciliation_lookback_days = 7
openai_cost_allocation_settlement_delay_hours = 24
openai_cost_review_retry_window_days = 7
# These values match Terraform defaults. The Cloud Shell deploy script appends
# the stack namespace unless you deliberately customize a collection name.
firestore_openai_cost_review_cases_collection = "openai_cost_review_cases_14v"
firestore_openai_cost_adjustment_work_collection = "openai_cost_adjustment_work_14v"
# This example is configured for isolated development: five shards every ten
# minutes. Production deployments should set capacity from measured throughput.
openai_cost_adjustment_shard_count = 5
openai_cost_adjustment_batch_size = 100
openai_cost_adjustment_concurrency = 8
openai_cost_adjustment_schedule = "*/10 * * * *"
# ceosystem1 is the dashboard display name. Set openai_project_id to its API ID
# (starts with proj_) before applying. The scheduler fails closed without it.
openai_project_name = "ceosystem14"
openai_project_id = "proj_4eySC9p8rW06MNkrnvYE9nqC"

# Prepaid wallet minimum-balance authorization and billing reconciliation.
# The gateway requires at least $0.05 available before each turn. This is an
# eligibility check only: the gateway does not place a monetary hold or debit.
# The worker prices usage and applies wallet debits asynchronously in batches.
# Provider-usage lookup has its own exponential-backoff lifecycle, independent
# of normal settlement or expiry of the worker lifecycle marker, and runs for up to
# seven days.
# Unresolved usage requires manual billing review but does not block new turns
# while the current available balance remains at or above the minimum; known
# late usage is collected when wallet funds are available.
billing_enforcement_enabled    = true
billing_minimum_balance_nanos  = 50000000
billing_reconciliation_enabled = true
# Keep the development billing group aligned with the OpenAI cost-adjustment
# group above. Increase shard counts and cadence only when the workload needs it.
billing_reconciliation_shard_count = 5
billing_reconciliation_batch_size = 100
billing_reconciliation_schedule = "*/10 * * * *"
billing_usage_reconciliation_lookup_batch_size = 32
billing_usage_reconciliation_concurrency = 8
billing_usage_reconciliation_initial_backoff_seconds = 300
billing_usage_reconciliation_max_backoff_seconds = 21600
billing_usage_reconciliation_retention_seconds = 604800
billing_batch_settlement_enabled = true
billing_contention_diagnostics_enabled = false
billing_batch_max_age_seconds = 300
billing_batch_session_idle_seconds = 300
billing_batch_max_turns = 20
billing_batch_max_exposure_nanos = 1000000000
deployment_environment         = "development"

# Optional: add Cloud Monitoring notification channel resource names for launch alerts.
alert_notification_channels = []
