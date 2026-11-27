#!/usr/bin/env bash
set -euo pipefail

# Deploy an isolated middleware stack. The default identity comes from the
# cloned repository directory; set MIDDLEWARE_STACK_NAME explicitly only when
# the directory name is unsuitable.

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || echo "ceo-dev123")}"
REGION="${REGION:-us-central1}"
REPOSITORY="${REPOSITORY:-ceosystem}"
TERRAFORM_PARALLELISM="${TERRAFORM_PARALLELISM:-3}"
if [[ ! "${TERRAFORM_PARALLELISM}" =~ ^([1-9]|10)$ ]]; then
  echo "ERROR: TERRAFORM_PARALLELISM must be an integer from 1 through 10; got '${TERRAFORM_PARALLELISM}'." >&2
  exit 2
fi
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

MIDDLEWARE_STACK_NAME="${MIDDLEWARE_STACK_NAME:-$(basename "${ROOT_DIR}")}"
MIDDLEWARE_IMAGE_PREFIX="${MIDDLEWARE_IMAGE_PREFIX:-${MIDDLEWARE_STACK_NAME}}"
FIRESTORE_NAMESPACE="${FIRESTORE_NAMESPACE:-${MIDDLEWARE_STACK_NAME//-/_}}"
if [ -z "${MIDDLEWARE_RESOURCE_PREFIX:-}" ]; then
  if [ "${#MIDDLEWARE_STACK_NAME}" -le 15 ]; then
    MIDDLEWARE_RESOURCE_PREFIX="${MIDDLEWARE_STACK_NAME}"
  else
    STACK_HASH="$(printf '%s' "${MIDDLEWARE_STACK_NAME}" | sha256sum | cut -c1-8)"
    MIDDLEWARE_RESOURCE_PREFIX="${MIDDLEWARE_STACK_NAME:0:6}-${STACK_HASH}"
  fi
fi
# Collection precedence is: explicit environment override, explicitly
# customized Terraform value, then a namespace-derived name when the configured
# value is still the Terraform default. This keeps template-owned state isolated
# across fresh clones while preserving deliberate custom collection names.
terraform_variable_default() {
  local variable_name="$1"
  sed -n "/^variable \"${variable_name}\" {/,/^}/p" \
    "${ROOT_DIR}/infra/terraform/variables.tf" \
    | sed -n 's/^[[:space:]]*default[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' \
    | head -n 1
}

# Read an explicit simple string assignment from terraform.tfvars first; when
# absent, fall back to the variable's declared default. The generated auto-tfvars
# therefore reflects the same user-configured values Terraform would otherwise use.
terraform_variable_value() {
  local variable_name="$1"
  local tfvars_file="${ROOT_DIR}/infra/terraform/terraform.tfvars"
  local configured_value=""

  if [ -f "${tfvars_file}" ]; then
    configured_value="$(sed -nE "s/^[[:space:]]*${variable_name}[[:space:]]*=[[:space:]]*\"([^\"]*)\"[[:space:]]*(#.*)?$/\\1/p" "${tfvars_file}" | tail -n 1)"
  fi
  if [ -n "${configured_value}" ]; then
    printf '%s' "${configured_value}"
  else
    terraform_variable_default "${variable_name}"
  fi
}

# Read integer-valued Terraform settings without confusing unquoted numbers
# with missing values. Keep this separate from terraform_variable_value(),
# which intentionally handles the string assignments used for names/secrets.
terraform_integer_variable_default() {
  local variable_name="$1"
  sed -n "/^variable \"${variable_name}\" {/,/^}/p" \
    "${ROOT_DIR}/infra/terraform/variables.tf" \
    | sed -nE 's/^[[:space:]]*default[[:space:]]*=[[:space:]]*([0-9]+)[[:space:]]*(#.*)?$/\1/p' \
    | head -n 1
}

terraform_integer_variable_value() {
  local variable_name="$1"
  local tfvars_file="${ROOT_DIR}/infra/terraform/terraform.tfvars"
  local configured_line=""

  if [ -f "${tfvars_file}" ] \
    && grep -Eq "^[[:space:]]*${variable_name}[[:space:]]*=" "${tfvars_file}"; then
    configured_line="$(sed -nE "/^[[:space:]]*${variable_name}[[:space:]]*=/p" "${tfvars_file}" | tail -n 1)"
    if [[ "${configured_line}" =~ ^[[:space:]]*${variable_name}[[:space:]]*=[[:space:]]*([0-9]+)[[:space:]]*(#.*)?$ ]]; then
      printf '%s' "${BASH_REMATCH[1]}"
    else
      echo "ERROR: ${variable_name} in ${tfvars_file} must be an unquoted whole number." >&2
      return 2
    fi
  else
    terraform_integer_variable_default "${variable_name}"
  fi
}

terraform_boolean_variable_default() {
  local variable_name="$1"
  sed -n "/^variable \"${variable_name}\" {/,/^}/p" \
    "${ROOT_DIR}/infra/terraform/variables.tf" \
    | sed -nE 's/^[[:space:]]*default[[:space:]]*=[[:space:]]*(true|false)[[:space:]]*(#.*)?$/\1/p' \
    | head -n 1
}

terraform_boolean_variable_value() {
  local variable_name="$1"
  local tfvars_file="${ROOT_DIR}/infra/terraform/terraform.tfvars"
  local configured_line=""

  if [ -f "${tfvars_file}" ] \
    && grep -Eq "^[[:space:]]*${variable_name}[[:space:]]*=" "${tfvars_file}"; then
    configured_line="$(sed -nE "/^[[:space:]]*${variable_name}[[:space:]]*=/p" "${tfvars_file}" | tail -n 1)"
    if [[ "${configured_line}" =~ ^[[:space:]]*${variable_name}[[:space:]]*=[[:space:]]*(true|false)[[:space:]]*(#.*)?$ ]]; then
      printf '%s' "${BASH_REMATCH[1]}"
    else
      echo "ERROR: ${variable_name} in ${tfvars_file} must be true or false." >&2
      return 2
    fi
  else
    terraform_boolean_variable_default "${variable_name}"
  fi
}

validate_openai_cost_reconciliation_lookback_days() {
  local value="$1"
  if [[ ! "${value}" =~ ^([1-9]|[1-9][0-9]|1[0-7][0-9]|180)$ ]]; then
    echo "ERROR: OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS must be an integer from 1 through 180; got '${value}'." >&2
    echo "       Set openai_cost_reconciliation_lookback_days to an unquoted integer in terraform.tfvars, or provide a valid environment override." >&2
    return 2
  fi
}

validate_openai_cost_allocation_settlement_delay_hours() {
  local value="$1"
  if [[ ! "${value}" =~ ^(0|[1-9]|[1-9][0-9]|1[0-5][0-9]|16[0-8])$ ]]; then
    echo "ERROR: OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS must be an integer from 0 through 168; got '${value}'." >&2
    echo "       Set openai_cost_allocation_settlement_delay_hours to an unquoted integer in terraform.tfvars, or provide a valid environment override." >&2
    return 2
  fi
}

validate_openai_cost_review_retry_window_days() {
  local value="$1"
  if [[ ! "${value}" =~ ^([1-9]|[1-9][0-9]|1[0-7][0-9]|180)$ ]]; then
    echo "ERROR: OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS must be an integer from 1 through 180; got '${value}'." >&2
    echo "       Set openai_cost_review_retry_window_days to an unquoted integer in terraform.tfvars, or provide a valid environment override." >&2
    return 2
  fi
}

validate_openai_cost_adjustment_settings() {
  local shards="$1" batch_size="$2" concurrency="$3"
  if [[ ! "${shards}" =~ ^[0-9]+$ ]] || (( shards < 1 || shards > 128 )); then
    echo "ERROR: OPENAI_COST_ADJUSTMENT_SHARD_COUNT must be an integer from 1 through 128." >&2
    return 2
  fi
  if [[ ! "${batch_size}" =~ ^[0-9]+$ ]] || (( batch_size < 1 || batch_size > 500 )); then
    echo "ERROR: OPENAI_COST_ADJUSTMENT_BATCH_SIZE must be an integer from 1 through 500." >&2
    return 2
  fi
  if [[ ! "${concurrency}" =~ ^[0-9]+$ ]] || (( concurrency < 1 || concurrency > 32 )); then
    echo "ERROR: OPENAI_COST_ADJUSTMENT_CONCURRENCY must be an integer from 1 through 32." >&2
    return 2
  fi
}

validate_billing_reconciliation_settings() {
  local shards="$1" batch_size="$2"
  if [[ ! "${shards}" =~ ^[0-9]+$ ]] || (( shards < 1 || shards > 128 )); then
    echo "ERROR: BILLING_RECONCILIATION_SHARD_COUNT must be an integer from 1 through 128." >&2
    return 2
  fi
  if [[ ! "${batch_size}" =~ ^[0-9]+$ ]] || (( batch_size < 1 || batch_size > 500 )); then
    echo "ERROR: BILLING_RECONCILIATION_BATCH_SIZE must be an integer from 1 through 500." >&2
    return 2
  fi
}

resolve_firestore_collection() {
  local environment_name="$1"
  local terraform_name="$2"
  local collection_prefix="$3"
  local environment_value=""
  local terraform_value=""
  local terraform_default=""

  if [[ -v "${environment_name}" ]]; then
    environment_value="${!environment_name}"
  fi
  if [[ -n "${environment_value}" ]]; then
    printf '%s' "${environment_value}"
    return
  fi

  if [ "${_SHARE_FLAG:-true}" = "false" ]; then
    case "${terraform_name}" in
      firestore_customer_wallets_collection|firestore_wallet_transactions_collection|firestore_customer_billing_periods_collection)
        printf '%s_%s' "${collection_prefix}" "${FIRESTORE_NAMESPACE}"
        return
        ;;
    esac
  fi

  terraform_value="$(terraform_variable_value "${terraform_name}")"
  case "${terraform_name}" in
    # These are deliberately shared across middleware stacks when central
    # billing is enabled. Keep their configured collection names verbatim.
    firestore_customer_wallets_collection|firestore_wallet_transactions_collection|firestore_customer_billing_periods_collection)
      printf '%s' "${terraform_value}"
      ;;
    *)
      terraform_default="$(terraform_variable_default "${terraform_name}")"
      if [[ -n "${terraform_value}" && "${terraform_value}" != "${terraform_default}" ]]; then
        printf '%s' "${terraform_value}"
      else
        printf '%s_%s' "${collection_prefix}" "${FIRESTORE_NAMESPACE}"
      fi
      ;;
  esac
}

# SuperApp Shared Billing:
# The SuperApp architecture shares customer wallets, transaction ledger, and
# subscription billing periods across Central Billing and all middleware stacks.
# If SHARE_CENTRAL_BILLING_COLLECTIONS is enabled (default: true), use the
# collection names configured in terraform.tfvars or variables.tf. The deploy
# script must not replace customized names with namespace-derived defaults.
# Set SHARE_CENTRAL_BILLING_COLLECTIONS=false only if deploying an isolated sandbox.
# Strict validation: SHARE_CENTRAL_BILLING_COLLECTIONS must be exactly true or false.
_SHARE_FLAG="${SHARE_CENTRAL_BILLING_COLLECTIONS:-true}"
case "${_SHARE_FLAG}" in
  true|false) ;;
  *)
    echo "ERROR: SHARE_CENTRAL_BILLING_COLLECTIONS must be 'true' or 'false', got '${_SHARE_FLAG}'." >&2
    exit 2
    ;;
esac

if [ "${_SHARE_FLAG}" = "true" ]; then
  # Fail closed on stale Cloud Shell environment variables that disagree with
  # the collection names configured for this deployment in Terraform.
  for shared_var in FIRESTORE_CUSTOMER_WALLETS_COLLECTION FIRESTORE_WALLET_TRANSACTIONS_COLLECTION FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION; do
    if [ -n "${!shared_var:-}" ]; then
      case "${shared_var}" in
        FIRESTORE_CUSTOMER_WALLETS_COLLECTION) terraform_name="firestore_customer_wallets_collection" ;;
        FIRESTORE_WALLET_TRANSACTIONS_COLLECTION) terraform_name="firestore_wallet_transactions_collection" ;;
        FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION) terraform_name="firestore_customer_billing_periods_collection" ;;
      esac
      expected="$(terraform_variable_value "${terraform_name}")"
      if [ "${!shared_var}" != "${expected}" ]; then
        if [ "${ALLOW_CUSTOM_SHARED_COLLECTIONS:-false}" = "true" ]; then
          echo "WARNING: ${shared_var} is explicitly set to '${!shared_var}' (differing from Terraform-configured '${expected}') with ALLOW_CUSTOM_SHARED_COLLECTIONS=true." >&2
        else
          echo "ERROR: ${shared_var} is set to '${!shared_var}' in the current shell environment." >&2
          echo "       With SHARE_CENTRAL_BILLING_COLLECTIONS=true, the Terraform-configured collection name is '${expected}'." >&2
          echo "       To prevent wallet desynchronization from stale Cloud Shell variables, either unset ${shared_var}," >&2
          echo "       or export ALLOW_CUSTOM_SHARED_COLLECTIONS=true if this override is intentional." >&2
          exit 2
        fi
      fi
    fi
  done
  FIRESTORE_CUSTOMER_WALLETS_COLLECTION="${FIRESTORE_CUSTOMER_WALLETS_COLLECTION:-$(terraform_variable_value firestore_customer_wallets_collection)}"
  FIRESTORE_WALLET_TRANSACTIONS_COLLECTION="${FIRESTORE_WALLET_TRANSACTIONS_COLLECTION:-$(terraform_variable_value firestore_wallet_transactions_collection)}"
  FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION="${FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION:-$(terraform_variable_value firestore_customer_billing_periods_collection)}"
else
  # Sharing is explicitly disabled (isolated sandbox). Any inherited
  # environment override would defeat the namespace-derived isolated default,
  # regardless of whether its name ends in the canonical _v3 suffix.
  for shared_var in FIRESTORE_CUSTOMER_WALLETS_COLLECTION FIRESTORE_WALLET_TRANSACTIONS_COLLECTION FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION; do
    if [ -n "${!shared_var:-}" ]; then
      if [ "${ALLOW_CUSTOM_SHARED_COLLECTIONS:-false}" != "true" ]; then
        echo "ERROR: ${shared_var} is set to '${!shared_var}' while SHARE_CENTRAL_BILLING_COLLECTIONS=false." >&2
        echo "       Unset ${shared_var} to use the stack-scoped name, or set ALLOW_CUSTOM_SHARED_COLLECTIONS=true only if this override is intentional." >&2
        exit 2
      fi
      echo "WARNING: ${shared_var}='${!shared_var}' overrides the stack-scoped name while SHARE_CENTRAL_BILLING_COLLECTIONS=false." >&2
    fi
  done
fi

FIRESTORE_THREADS_COLLECTION="$(resolve_firestore_collection FIRESTORE_THREADS_COLLECTION firestore_threads_collection agent_threads)"
FIRESTORE_SESSION_TURN_CLAIMS_COLLECTION="$(resolve_firestore_collection FIRESTORE_SESSION_TURN_CLAIMS_COLLECTION firestore_session_turn_claims_collection session_turn_claims)"
FIRESTORE_MESSAGES_SUBCOLLECTION="$(resolve_firestore_collection FIRESTORE_MESSAGES_SUBCOLLECTION firestore_messages_subcollection messages)"
FIRESTORE_IDEMPOTENCY_COLLECTION="$(resolve_firestore_collection FIRESTORE_IDEMPOTENCY_COLLECTION firestore_idempotency_collection processed_events)"
FIRESTORE_BILLING_LEDGER_COLLECTION="$(resolve_firestore_collection FIRESTORE_BILLING_LEDGER_COLLECTION firestore_billing_ledger_collection agent_billing_ledger)"
FIRESTORE_CUSTOMER_WALLETS_COLLECTION="$(resolve_firestore_collection FIRESTORE_CUSTOMER_WALLETS_COLLECTION firestore_customer_wallets_collection customer_wallets)"
FIRESTORE_BILLING_RESERVATIONS_COLLECTION="$(resolve_firestore_collection FIRESTORE_BILLING_RESERVATIONS_COLLECTION firestore_billing_reservations_collection billing_reservations)"
FIRESTORE_WALLET_TRANSACTIONS_COLLECTION="$(resolve_firestore_collection FIRESTORE_WALLET_TRANSACTIONS_COLLECTION firestore_wallet_transactions_collection wallet_transactions)"
FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION="$(resolve_firestore_collection FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION firestore_customer_billing_periods_collection customer_billing_periods)"
FIRESTORE_OPENAI_COSTS_COLLECTION="$(resolve_firestore_collection FIRESTORE_OPENAI_COSTS_COLLECTION firestore_openai_costs_collection openai_provider_costs)"
FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION="$(resolve_firestore_collection FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION firestore_openai_cost_allocations_collection openai_cost_allocations)"
FIRESTORE_OPENAI_COST_REVIEW_CASES_COLLECTION="$(resolve_firestore_collection FIRESTORE_OPENAI_COST_REVIEW_CASES_COLLECTION firestore_openai_cost_review_cases_collection openai_cost_review_cases)"
FIRESTORE_OPENAI_COST_ADJUSTMENT_WORK_COLLECTION="$(resolve_firestore_collection FIRESTORE_OPENAI_COST_ADJUSTMENT_WORK_COLLECTION firestore_openai_cost_adjustment_work_collection openai_cost_adjustment_work)"
OPENAI_ADMIN_API_KEY_SECRET_ID="${OPENAI_ADMIN_API_KEY_SECRET_ID:-$(terraform_variable_value openai_admin_api_key_secret_id)}"
OPENAI_ADMIN_API_KEY_SECRET_VERSION="${OPENAI_ADMIN_API_KEY_SECRET_VERSION:-$(terraform_variable_value openai_admin_api_key_secret_version)}"
OPENAI_PROJECT_ID="${OPENAI_PROJECT_ID:-$(terraform_variable_value openai_project_id)}"
OPENAI_PROJECT_NAME="${OPENAI_PROJECT_NAME:-$(terraform_variable_value openai_project_name)}"
OPENAI_HOSTED_CONTAINER_SIZE="${OPENAI_HOSTED_CONTAINER_SIZE:-$(terraform_variable_value openai_hosted_container_size)}"
OPENAI_HOSTED_CONTAINER_SIZE="$(printf '%s' "${OPENAI_HOSTED_CONTAINER_SIZE:-medium}" | tr '[:upper:]' '[:lower:]' | xargs)"
case "${OPENAI_HOSTED_CONTAINER_SIZE}" in
  small|medium|large) ;;
  *) echo "ERROR: OPENAI_HOSTED_CONTAINER_SIZE must be small, medium, or large." >&2; exit 2 ;;
esac
OPENAI_COST_RECONCILIATION_SCHEDULE="${OPENAI_COST_RECONCILIATION_SCHEDULE:-$(terraform_variable_value openai_cost_reconciliation_schedule)}"
OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS="${OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS:-$(terraform_integer_variable_value openai_cost_reconciliation_lookback_days)}"
validate_openai_cost_reconciliation_lookback_days "${OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS}"
OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS="${OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS:-$(terraform_integer_variable_value openai_cost_allocation_settlement_delay_hours)}"
validate_openai_cost_allocation_settlement_delay_hours "${OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS}"
OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS="${OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS:-$(terraform_integer_variable_value openai_cost_review_retry_window_days)}"
validate_openai_cost_review_retry_window_days "${OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS}"
OPENAI_COST_ADJUSTMENT_SHARD_COUNT="${OPENAI_COST_ADJUSTMENT_SHARD_COUNT:-$(terraform_integer_variable_value openai_cost_adjustment_shard_count)}"
OPENAI_COST_ADJUSTMENT_BATCH_SIZE="${OPENAI_COST_ADJUSTMENT_BATCH_SIZE:-$(terraform_integer_variable_value openai_cost_adjustment_batch_size)}"
OPENAI_COST_ADJUSTMENT_CONCURRENCY="${OPENAI_COST_ADJUSTMENT_CONCURRENCY:-$(terraform_integer_variable_value openai_cost_adjustment_concurrency)}"
validate_openai_cost_adjustment_settings "${OPENAI_COST_ADJUSTMENT_SHARD_COUNT}" "${OPENAI_COST_ADJUSTMENT_BATCH_SIZE}" "${OPENAI_COST_ADJUSTMENT_CONCURRENCY}"
OPENAI_COST_ADJUSTMENT_SCHEDULE="${OPENAI_COST_ADJUSTMENT_SCHEDULE:-$(terraform_variable_value openai_cost_adjustment_schedule)}"
OPENAI_COST_AGGREGATION_MODE="${OPENAI_COST_AGGREGATION_MODE:-$(terraform_variable_value openai_cost_aggregation_mode)}"
case "${OPENAI_COST_AGGREGATION_MODE}" in
  firestore|bigquery_shadow|bigquery) ;;
  *) echo "ERROR: OPENAI_COST_AGGREGATION_MODE must be firestore, bigquery_shadow, or bigquery." >&2; exit 2 ;;
esac
BIGQUERY_USAGE_DATASET_ID="${BIGQUERY_USAGE_DATASET_ID:-$(terraform_variable_value bigquery_usage_dataset_id)}"
if [[ -z "${BIGQUERY_USAGE_DATASET_ID}" ]]; then
  echo "ERROR: BIGQUERY_USAGE_DATASET_ID must not be empty." >&2
  exit 2
fi
if [[ ! "${BIGQUERY_USAGE_DATASET_ID}" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "ERROR: BIGQUERY_USAGE_DATASET_ID may contain only letters, digits, and underscores." >&2
  exit 2
fi
if [[ "${BIGQUERY_USAGE_DATASET_ID}" == "$(terraform_variable_default bigquery_usage_dataset_id)" ]]; then
  BIGQUERY_USAGE_DATASET_ID="${BIGQUERY_USAGE_DATASET_ID}_${FIRESTORE_NAMESPACE}"
fi
if (( ${#BIGQUERY_USAGE_DATASET_ID} > 1024 )); then
  echo "ERROR: BIGQUERY_USAGE_DATASET_ID must not exceed 1024 characters." >&2
  exit 2
fi
BIGQUERY_USAGE_LOCATION="${BIGQUERY_USAGE_LOCATION:-$(terraform_variable_value bigquery_usage_location)}"
if [[ -z "${BIGQUERY_USAGE_LOCATION}" ]]; then
  echo "ERROR: BIGQUERY_USAGE_LOCATION must not be empty." >&2
  exit 2
fi
if [[ ! "${BIGQUERY_USAGE_LOCATION}" =~ ^[A-Za-z0-9-]+$ ]]; then
  echo "ERROR: BIGQUERY_USAGE_LOCATION may contain only letters, digits, and hyphens." >&2
  exit 2
fi
BIGQUERY_USAGE_EXPORT_BATCH_SIZE="${BIGQUERY_USAGE_EXPORT_BATCH_SIZE:-$(terraform_integer_variable_value bigquery_usage_export_batch_size)}"
if [[ ! "${BIGQUERY_USAGE_EXPORT_BATCH_SIZE}" =~ ^[0-9]+$ ]] || (( BIGQUERY_USAGE_EXPORT_BATCH_SIZE < 1 || BIGQUERY_USAGE_EXPORT_BATCH_SIZE > 1000 )); then
  echo "ERROR: BIGQUERY_USAGE_EXPORT_BATCH_SIZE must be an integer from 1 through 1000." >&2
  exit 2
fi
BQ_OUTBOX_DEFAULT="$(terraform_variable_default firestore_bigquery_usage_outbox_collection)"
FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION="${FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION:-$(terraform_variable_value firestore_bigquery_usage_outbox_collection)}"
if [[ "${FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION}" == "${BQ_OUTBOX_DEFAULT}" ]]; then
  FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION="${BQ_OUTBOX_DEFAULT}_${FIRESTORE_NAMESPACE}"
fi
BILLING_RECONCILIATION_SHARD_COUNT="${BILLING_RECONCILIATION_SHARD_COUNT:-$(terraform_integer_variable_value billing_reconciliation_shard_count)}"
BILLING_RECONCILIATION_BATCH_SIZE="${BILLING_RECONCILIATION_BATCH_SIZE:-$(terraform_integer_variable_value billing_reconciliation_batch_size)}"
validate_billing_reconciliation_settings "${BILLING_RECONCILIATION_SHARD_COUNT}" "${BILLING_RECONCILIATION_BATCH_SIZE}"
BILLING_RECONCILIATION_SCHEDULE="${BILLING_RECONCILIATION_SCHEDULE:-$(terraform_variable_value billing_reconciliation_schedule)}"
BILLING_CONTENTION_DIAGNOSTICS_ENABLED="${BILLING_CONTENTION_DIAGNOSTICS_ENABLED:-$(terraform_boolean_variable_value billing_contention_diagnostics_enabled)}"
case "${BILLING_CONTENTION_DIAGNOSTICS_ENABLED}" in
  true|false) ;;
  *) echo "ERROR: BILLING_CONTENTION_DIAGNOSTICS_ENABLED must be true or false." >&2; exit 2 ;;
esac
OPENAI_COST_RECONCILIATION_ENABLED="${OPENAI_COST_RECONCILIATION_ENABLED:-$(terraform_boolean_variable_value openai_cost_reconciliation_enabled)}"
case "${OPENAI_COST_RECONCILIATION_ENABLED}" in
  true|false) ;;
  *) echo "ERROR: OPENAI_COST_RECONCILIATION_ENABLED must be true or false." >&2; exit 2 ;;
esac
OPENAI_COST_ALLOCATION_ENABLED="${OPENAI_COST_ALLOCATION_ENABLED:-$(terraform_boolean_variable_value openai_cost_allocation_enabled)}"
case "${OPENAI_COST_ALLOCATION_ENABLED}" in
  true|false) ;;
  *) echo "ERROR: OPENAI_COST_ALLOCATION_ENABLED must be true or false." >&2; exit 2 ;;
esac
if [ "${OPENAI_COST_ALLOCATION_ENABLED}" = "true" ] && (( OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS > OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS )); then
  echo "ERROR: OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS must not exceed OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS when customer allocation is enabled." >&2
  exit 2
fi
OPENAI_COST_PROJECT_EXCLUSIVE="${OPENAI_COST_PROJECT_EXCLUSIVE:-$(terraform_boolean_variable_value openai_cost_project_exclusive)}"
case "${OPENAI_COST_PROJECT_EXCLUSIVE}" in
  true|false) ;;
  *) echo "ERROR: OPENAI_COST_PROJECT_EXCLUSIVE must be true or false." >&2; exit 2 ;;
esac
if [ "${OPENAI_COST_ALLOCATION_ENABLED}" = "true" ] && [ "${OPENAI_COST_RECONCILIATION_ENABLED}" != "true" ]; then
  echo "ERROR: Enable OPENAI_COST_RECONCILIATION_ENABLED when customer OpenAI cost allocation is enabled." >&2
  exit 2
fi
if [ "${OPENAI_COST_ALLOCATION_ENABLED}" = "true" ] && [ "${OPENAI_COST_PROJECT_EXCLUSIVE}" != "true" ]; then
  echo "ERROR: Set OPENAI_COST_PROJECT_EXCLUSIVE=true only when the configured OpenAI project is reserved for middleware-created agent sessions; dashboard or other application usage cannot be separated by Firebase user." >&2
  exit 2
fi
if [ "${OPENAI_COST_RECONCILIATION_ENABLED}" = "true" ]; then
  if [ -z "${OPENAI_ADMIN_API_KEY_SECRET_ID}" ]; then
    echo "ERROR: Set OPENAI_ADMIN_API_KEY_SECRET_ID or openai_admin_api_key_secret_id before enabling daily OpenAI cost reconciliation." >&2
    exit 2
  fi
  if [[ ! "${OPENAI_PROJECT_ID}" =~ ^proj_[A-Za-z0-9]+$ ]]; then
    echo "ERROR: Set OPENAI_PROJECT_ID or openai_project_id to the OpenAI project API ID (proj_...), not its dashboard display name." >&2
    exit 2
  fi
  if ! gcloud secrets describe "${OPENAI_ADMIN_API_KEY_SECRET_ID}" --project="${PROJECT_ID}" --format="value(name)" >/dev/null 2>&1; then
    echo "ERROR: Secret '${OPENAI_ADMIN_API_KEY_SECRET_ID}' does not exist in project '${PROJECT_ID}'. Create it and add an OpenAI organization admin key before deployment." >&2
    exit 2
  fi
fi
DEPLOYMENT_ENV="${DEPLOYMENT_ENV:-development}"
ALERT_NOTIFICATION_CHANNELS_JSON="${ALERT_NOTIFICATION_CHANNELS_JSON:-[]}"
ALLOWED_ORIGINS_JSON="${ALLOWED_ORIGINS_JSON:-}"
if [ -z "${ALLOWED_ORIGINS_JSON}" ]; then
  ALLOWED_ORIGINS="${ALLOWED_ORIGINS:-https://ceoappdev.flutterflow.app}"
  ALLOWED_ORIGINS_JSON="$(python3 -c 'import json,sys; print(json.dumps([item.strip() for item in sys.argv[1].split(",") if item.strip()]))' "${ALLOWED_ORIGINS}")"
fi

case "${DEPLOYMENT_ENV}" in
  prod) DEPLOYMENT_ENV="production" ;;
  dev) DEPLOYMENT_ENV="development" ;;
  stage) DEPLOYMENT_ENV="staging" ;;
  development|staging|production) ;;
  *) echo "ERROR: DEPLOYMENT_ENV must be development, staging, or production (or dev/stage/prod)." >&2; exit 2 ;;
esac

if [ "${DEPLOYMENT_ENV}" = "production" ] && [ "${ALLOWED_ORIGINS:-}" = "https://ceoappdev.flutterflow.app" ] && [ "${ALLOW_DEV_ORIGIN_IN_PROD:-false}" != "true" ]; then
  echo "WARNING: Deploying to production with default development origin: https://ceoappdev.flutterflow.app" >&2
  echo "         Set ALLOWED_ORIGINS to your production domain(s), e.g. ALLOWED_ORIGINS='https://app.yourdomain.com'" >&2
fi

if ! ALERT_NOTIFICATION_CHANNEL_COUNT="$(python3 -c 'import json,sys; value=json.loads(sys.argv[1]); assert isinstance(value,list) and all(isinstance(item,str) and item.strip() for item in value); print(len(value))' "${ALERT_NOTIFICATION_CHANNELS_JSON}" 2>/dev/null)"; then
  echo "ERROR: ALERT_NOTIFICATION_CHANNELS_JSON must be a JSON array of Cloud Monitoring channel resource names." >&2
  exit 2
fi

if [ "${DEPLOYMENT_ENV}" = "production" ]; then
  if [ "${PROJECT_ID}" = "ceo-dev123" ] && [ "${ALLOW_DEV_PROJECT_IN_PROD:-false}" != "true" ]; then
    echo "ERROR: PROJECT_ID is set to placeholder development project 'ceo-dev123' in a production deployment." >&2
    echo "Set PROJECT_ID to your active production project, or export ALLOW_DEV_PROJECT_IN_PROD=true if intentional." >&2
    exit 2
  fi
  if grep -Eq 'ceo-dev123|281577273798' "${ROOT_DIR}/config/agents.prod.yaml" && [ "${PRODUCTION_AGENT_TARGETS_REVIEWED:-false}" != "true" ]; then
    echo "ERROR: config/agents.prod.yaml still contains known development agent targets." >&2
    echo "Replace them with reviewed production targets, or set PRODUCTION_AGENT_TARGETS_REVIEWED=true only after confirming they are intentional." >&2
    exit 2
  fi
  if [ "${ALERT_NOTIFICATION_CHANNEL_COUNT}" -lt 1 ]; then
    echo "ERROR: Production deployments require ALERT_NOTIFICATION_CHANNELS_JSON with at least one notification channel." >&2
    exit 2
  fi
fi

# A copied template must not silently try to create or import legacy v3/v4
# resources. New stacks derive isolated stack-scoped names automatically unless
# explicitly customized in terraform.tfvars or environment variables.
if [ "${ALLOW_LEGACY_RESOURCE_NAMES:-false}" != "true" ]; then
  for LEGACY_NAME in \
    "ceoagent-gateway-v3" \
    "ceoagent-persistence-worker-v3" \
    "ceoagent-gateway-sa-v3" \
    "ceoagent-worker-sa-v3" \
    "ceoagent-eventarc-sa-v3" \
    "ceoagent-reconciler-sa-v3" \
    "agent-turn-events-v3" \
    "openaiagenticv4-gateway" \
    "openaiagenticv4-worker" \
    "openaiagenticv4-gateway-sa" \
    "openaiagenticv4-worker-sa" \
    "openaiagenticv4-eventarc-sa" \
    "openaiagenticv4-reconciler-sa" \
    "agent-turn-events-openaiagenticv4" \
    "proj_c1XUkF99mP4chgE6Ze8vYKQH"; do
    if grep -Fq "default     = \"${LEGACY_NAME}\"" "${ROOT_DIR}/infra/terraform/variables.tf"; then
      echo "ERROR: infra/terraform/variables.tf still contains inherited resource name ${LEGACY_NAME}." >&2
      echo "Set unique service, service-account, and Pub/Sub names for this stack before deploying." >&2
      echo "ALLOW_LEGACY_RESOURCE_NAMES=true is only for a reviewed update of an original legacy stack." >&2
      exit 2
    fi
  done
fi

resolve_stack_resource_name() {
  local env_name="$1"
  local tf_name="$2"
  local derived_value="$3"
  local env_value=""
  if [[ -v "${env_name}" ]]; then
    env_value="${!env_name}"
  fi
  if [[ -n "${env_value}" ]]; then
    printf '%s' "${env_value}"
    return
  fi
  local configured_value
  configured_value="$(terraform_variable_value "${tf_name}")"
  local default_value
  default_value="$(terraform_variable_default "${tf_name}")"
  if [[ -n "${configured_value}" && "${configured_value}" != "${default_value}" ]]; then
    printf '%s' "${configured_value}"
  else
    printf '%s' "${derived_value}"
  fi
}

export TF_VAR_gateway_service_name="$(resolve_stack_resource_name GATEWAY_SERVICE_NAME gateway_service_name "${MIDDLEWARE_RESOURCE_PREFIX}-gateway")"
export TF_VAR_worker_service_name="$(resolve_stack_resource_name WORKER_SERVICE_NAME worker_service_name "${MIDDLEWARE_RESOURCE_PREFIX}-persistence-worker")"
export TF_VAR_gateway_service_account_name="$(resolve_stack_resource_name GATEWAY_SERVICE_ACCOUNT_NAME gateway_service_account_name "${MIDDLEWARE_RESOURCE_PREFIX}-gateway-sa")"
export TF_VAR_worker_service_account_name="$(resolve_stack_resource_name WORKER_SERVICE_ACCOUNT_NAME worker_service_account_name "${MIDDLEWARE_RESOURCE_PREFIX}-worker-sa")"
export TF_VAR_eventarc_service_account_name="$(resolve_stack_resource_name EVENTARC_SERVICE_ACCOUNT_NAME eventarc_service_account_name "${MIDDLEWARE_RESOURCE_PREFIX}-eventarc-sa")"
export TF_VAR_billing_reconciler_service_account_name="$(resolve_stack_resource_name BILLING_RECONCILER_SERVICE_ACCOUNT_NAME billing_reconciler_service_account_name "${MIDDLEWARE_RESOURCE_PREFIX}-reconciler-sa")"
export TF_VAR_pubsub_topic_name="$(resolve_stack_resource_name PUBSUB_TOPIC_NAME pubsub_topic_name "${MIDDLEWARE_RESOURCE_PREFIX}-turn-events")"

if [[ ! "${MIDDLEWARE_STACK_NAME}" =~ ^[a-z][a-z0-9-]*$ ]]; then
  echo "ERROR: MIDDLEWARE_STACK_NAME must contain only lowercase letters, digits, and hyphens, and start with a letter." >&2
  exit 2
fi
if [[ ! "${MIDDLEWARE_IMAGE_PREFIX}" =~ ^[a-z][a-z0-9-]*$ ]]; then
  echo "ERROR: MIDDLEWARE_IMAGE_PREFIX must contain only lowercase letters, digits, and hyphens, and start with a letter." >&2
  exit 2
fi
if [[ ! "${FIRESTORE_NAMESPACE}" =~ ^[a-z][a-z0-9_]*$ ]]; then
  echo "ERROR: FIRESTORE_NAMESPACE must contain only lowercase letters, digits, and underscores, and start with a letter." >&2
  exit 2
fi

validate_firestore_collection() {
  local variable_name="$1"
  local collection_name="${!variable_name}"
  if [[ ! "${collection_name}" =~ ^[A-Za-z][A-Za-z0-9_-]{0,1499}$ ]]; then
    echo "ERROR: ${variable_name} must be a valid simple Firestore collection ID (1-1500 ASCII letters, digits, underscores, or hyphens; first character must be a letter)." >&2
    exit 2
  fi
}

for firestore_collection_variable in \
  FIRESTORE_THREADS_COLLECTION \
  FIRESTORE_SESSION_TURN_CLAIMS_COLLECTION \
  FIRESTORE_MESSAGES_SUBCOLLECTION \
  FIRESTORE_IDEMPOTENCY_COLLECTION \
  FIRESTORE_BILLING_LEDGER_COLLECTION \
  FIRESTORE_CUSTOMER_WALLETS_COLLECTION \
  FIRESTORE_BILLING_RESERVATIONS_COLLECTION \
  FIRESTORE_WALLET_TRANSACTIONS_COLLECTION \
  FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION \
  FIRESTORE_OPENAI_COSTS_COLLECTION; do
  validate_firestore_collection "${firestore_collection_variable}"
done
validate_firestore_collection FIRESTORE_OPENAI_COST_REVIEW_CASES_COLLECTION
validate_firestore_collection FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION

# Resolve only this stack's images. Never fall back to another stack's image,
# because a successful deploy with the wrong image is worse than a fast failure.
if [ -n "${TAG:-}" ] && [ "${TAG}" != "latest" ]; then
  GATEWAY_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${MIDDLEWARE_IMAGE_PREFIX}-gateway:${TAG}"
  WORKER_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${MIDDLEWARE_IMAGE_PREFIX}-persistence-worker:${TAG}"
else
  echo "--> Resolving this stack's :latest image digests from Artifact Registry..."
  GATEWAY_NAME="${MIDDLEWARE_IMAGE_PREFIX}-gateway"
  WORKER_NAME="${MIDDLEWARE_IMAGE_PREFIX}-persistence-worker"

  GATEWAY_DIGEST="$(gcloud artifacts docker images describe "${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${GATEWAY_NAME}:latest" --format='value(image_summary.digest)' 2>/dev/null || true)"
  WORKER_DIGEST="$(gcloud artifacts docker images describe "${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${WORKER_NAME}:latest" --format='value(image_summary.digest)' 2>/dev/null || true)"

  if [ -z "${GATEWAY_DIGEST}" ] || [ -z "${WORKER_DIGEST}" ]; then
    echo "ERROR: One or more ${MIDDLEWARE_IMAGE_PREFIX} images are missing. Run cloudshell_build_middleware.sh successfully first, or pass TAG=<git-sha>." >&2
    exit 1
  fi

  GATEWAY_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${GATEWAY_NAME}@${GATEWAY_DIGEST}"
  WORKER_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY}/${WORKER_NAME}@${WORKER_DIGEST}"
fi

# A unique remote-state namespace prevents a copied template from claiming an
# existing middleware's resources. Existing legacy stacks must pass their old
# TF_STATE_PREFIX explicitly until they are deliberately migrated.
TF_STATE_PREFIX="${TF_STATE_PREFIX:-stacks/${MIDDLEWARE_STACK_NAME}/middleware}"

echo "================================================================="
echo " Deploying Middleware Infrastructure (Terraform)"
echo " Project ID          : ${PROJECT_ID}"
echo " Region              : ${REGION}"
echo " Stack Name          : ${MIDDLEWARE_STACK_NAME}"
echo " Image Prefix        : ${MIDDLEWARE_IMAGE_PREFIX}"
echo " Firestore Namespace : ${FIRESTORE_NAMESPACE}"
echo " Firestore Collections:"
echo "   threads                  : ${FIRESTORE_THREADS_COLLECTION}"
echo "   session turn claims     : ${FIRESTORE_SESSION_TURN_CLAIMS_COLLECTION}"
echo "   messages subcollection   : ${FIRESTORE_MESSAGES_SUBCOLLECTION}"
echo "   idempotency              : ${FIRESTORE_IDEMPOTENCY_COLLECTION}"
echo "   billing ledger           : ${FIRESTORE_BILLING_LEDGER_COLLECTION}"
echo "   customer wallets         : ${FIRESTORE_CUSTOMER_WALLETS_COLLECTION}"
echo "   billing reservations     : ${FIRESTORE_BILLING_RESERVATIONS_COLLECTION}"
echo "   wallet transactions      : ${FIRESTORE_WALLET_TRANSACTIONS_COLLECTION}"
echo "   customer billing periods : ${FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION}"
echo "   OpenAI provider costs    : ${FIRESTORE_OPENAI_COSTS_COLLECTION}"
echo "   OpenAI allocation state  : ${FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION}"
echo "   OpenAI review cases      : ${FIRESTORE_OPENAI_COST_REVIEW_CASES_COLLECTION}"
echo "   OpenAI adjustment work   : ${FIRESTORE_OPENAI_COST_ADJUSTMENT_WORK_COLLECTION}"
echo "   BigQuery usage outbox    : ${FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION}"
echo " Usage aggregation mode    : ${OPENAI_COST_AGGREGATION_MODE}"
if [ "${OPENAI_COST_AGGREGATION_MODE}" = "bigquery_shadow" ] || [ "${OPENAI_COST_AGGREGATION_MODE}" = "bigquery" ]; then
  echo " BigQuery dataset          : ${BIGQUERY_USAGE_DATASET_ID} (${BIGQUERY_USAGE_LOCATION})"
  echo " BigQuery export batch     : ${BIGQUERY_USAGE_EXPORT_BATCH_SIZE}"
fi
echo " OpenAI Session Environment: openai_hosted (${OPENAI_HOSTED_CONTAINER_SIZE})"
echo " OpenAI Review Retry Days : ${OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS}"
echo " State Prefix        : ${TF_STATE_PREFIX}"
echo " Terraform Parallelism: ${TERRAFORM_PARALLELISM}"
echo " Gateway Image       : ${GATEWAY_IMAGE}"
echo " Worker Image        : ${WORKER_IMAGE}"
echo "================================================================="

cd "${ROOT_DIR}/infra/terraform"
TF_TEMP_DIR="$(mktemp -d)"
BACKEND_CONFIG_FILE="${TF_TEMP_DIR}/backend.hcl"
TF_VARS_FILE="${TF_TEMP_DIR}/middleware.auto.tfvars.json"
PLAN_FILE="${TF_TEMP_DIR}/middleware.tfplan"
trap 'rm -f -- "${BACKEND_CONFIG_FILE}" "${TF_VARS_FILE}" "${PLAN_FILE}"; rmdir -- "${TF_TEMP_DIR}" 2>/dev/null || true' EXIT

# In Google Cloud Shell, Terraform's default metadata-server OAuth flow can fail
# mid-apply with "oauth2/google: invalid token JSON from metadata: EOF", while a
# static GOOGLE_OAUTH_ACCESS_TOKEN cannot auto-refresh mid-apply and fails with
# 401 ACCESS_TOKEN_TYPE_UNSUPPORTED once the token expires or is invalidated.
# Prefer real, auto-refreshing Application Default Credentials (ADC) or an
# explicit GOOGLE_APPLICATION_CREDENTIALS file so Terraform refreshes tokens
# directly against oauth2.googleapis.com throughout long applies.
ensure_terraform_google_credentials() {
  if [ -n "${GOOGLE_APPLICATION_CREDENTIALS:-}" ]; then
    if [ ! -f "${GOOGLE_APPLICATION_CREDENTIALS}" ]; then
      echo "ERROR: GOOGLE_APPLICATION_CREDENTIALS points to a missing file: ${GOOGLE_APPLICATION_CREDENTIALS}" >&2
      return 2
    fi
    return 0
  fi

  if [ -n "${GOOGLE_CREDENTIALS:-}" ] || [ -n "${GOOGLE_OAUTH_ACCESS_TOKEN:-}" ]; then
    if [ -n "${GOOGLE_OAUTH_ACCESS_TOKEN:-}" ]; then
      echo "WARNING: Using caller-supplied static GOOGLE_OAUTH_ACCESS_TOKEN; Terraform cannot refresh it if apply outlives the token." >&2
    fi
    return 0
  fi

  if [ "${USE_APPLICATION_DEFAULT_CREDENTIALS:-true}" != "true" ]; then
    return 0
  fi

  local adc_file="${CLOUDSDK_CONFIG:-${HOME}/.config/gcloud}/application_default_credentials.json"
  if [ ! -f "${adc_file}" ] || ! gcloud auth application-default print-access-token >/dev/null 2>&1; then
    if [ -t 0 ]; then
      echo "--> Application Default Credentials (ADC) are missing or expired (${adc_file})."
      echo "    Running 'gcloud auth application-default login' so Terraform uses auto-refreshing credentials..."
      gcloud auth application-default login
    else
      echo "ERROR: Application Default Credentials are missing or expired (${adc_file})." >&2
      echo "       Run 'gcloud auth application-default login' first, or set GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json." >&2
      return 2
    fi
  fi

  if [ ! -f "${adc_file}" ] || ! gcloud auth application-default print-access-token >/dev/null 2>&1; then
    echo "ERROR: Application Default Credentials still could not mint an access token (${adc_file})." >&2
    echo "       Run 'gcloud auth application-default login' and retry." >&2
    return 2
  fi

  export GOOGLE_APPLICATION_CREDENTIALS="${adc_file}"
}

cat > "${BACKEND_CONFIG_FILE}" <<EOF
bucket = "${PROJECT_ID}-tfstate"
prefix = "${TF_STATE_PREFIX}"
EOF

ensure_terraform_google_credentials
terraform init -backend-config="${BACKEND_CONFIG_FILE}" -reconfigure

cat > "${TF_VARS_FILE}" <<EOF
{
  "project_id": "${PROJECT_ID}",
  "region": "${REGION}",
  "gateway_image": "${GATEWAY_IMAGE}",
  "worker_image": "${WORKER_IMAGE}",
  "deployment_environment": "${DEPLOYMENT_ENV}",
  "alert_notification_channels": ${ALERT_NOTIFICATION_CHANNELS_JSON},
  "allowed_origins": ${ALLOWED_ORIGINS_JSON},
  "billing_enforcement_enabled": true,
  "billing_reconciliation_enabled": true,
  "billing_reconciliation_shard_count": ${BILLING_RECONCILIATION_SHARD_COUNT},
  "billing_reconciliation_batch_size": ${BILLING_RECONCILIATION_BATCH_SIZE},
  "billing_reconciliation_schedule": "${BILLING_RECONCILIATION_SCHEDULE}",
  "billing_batch_settlement_enabled": true,
  "billing_contention_diagnostics_enabled": ${BILLING_CONTENTION_DIAGNOSTICS_ENABLED},
  "openai_cost_reconciliation_enabled": ${OPENAI_COST_RECONCILIATION_ENABLED},
  "openai_cost_allocation_enabled": ${OPENAI_COST_ALLOCATION_ENABLED},
  "openai_cost_aggregation_mode": "${OPENAI_COST_AGGREGATION_MODE}",
  "bigquery_usage_dataset_id": "${BIGQUERY_USAGE_DATASET_ID}",
  "bigquery_usage_location": "${BIGQUERY_USAGE_LOCATION}",
  "bigquery_usage_export_batch_size": ${BIGQUERY_USAGE_EXPORT_BATCH_SIZE},
  "openai_cost_project_exclusive": ${OPENAI_COST_PROJECT_EXCLUSIVE},
  "openai_cost_reconciliation_schedule": "${OPENAI_COST_RECONCILIATION_SCHEDULE}",
  "openai_cost_reconciliation_lookback_days": ${OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS},
  "openai_cost_allocation_settlement_delay_hours": ${OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS},
  "openai_cost_review_retry_window_days": ${OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS},
  "openai_cost_adjustment_shard_count": ${OPENAI_COST_ADJUSTMENT_SHARD_COUNT},
  "openai_cost_adjustment_batch_size": ${OPENAI_COST_ADJUSTMENT_BATCH_SIZE},
  "openai_cost_adjustment_concurrency": ${OPENAI_COST_ADJUSTMENT_CONCURRENCY},
  "openai_cost_adjustment_schedule": "${OPENAI_COST_ADJUSTMENT_SCHEDULE}",
  "openai_admin_api_key_secret_id": "${OPENAI_ADMIN_API_KEY_SECRET_ID}",
  "openai_admin_api_key_secret_version": "${OPENAI_ADMIN_API_KEY_SECRET_VERSION}",
  "openai_project_id": "${OPENAI_PROJECT_ID}",
  "openai_project_name": "${OPENAI_PROJECT_NAME}",
  "openai_hosted_container_size": "${OPENAI_HOSTED_CONTAINER_SIZE}",
  "firestore_threads_collection": "${FIRESTORE_THREADS_COLLECTION}",
  "firestore_session_turn_claims_collection": "${FIRESTORE_SESSION_TURN_CLAIMS_COLLECTION}",
  "firestore_messages_subcollection": "${FIRESTORE_MESSAGES_SUBCOLLECTION}",
  "firestore_idempotency_collection": "${FIRESTORE_IDEMPOTENCY_COLLECTION}",
  "firestore_billing_ledger_collection": "${FIRESTORE_BILLING_LEDGER_COLLECTION}",
  "firestore_customer_wallets_collection": "${FIRESTORE_CUSTOMER_WALLETS_COLLECTION}",
  "firestore_billing_reservations_collection": "${FIRESTORE_BILLING_RESERVATIONS_COLLECTION}",
  "firestore_wallet_transactions_collection": "${FIRESTORE_WALLET_TRANSACTIONS_COLLECTION}",
  "firestore_customer_billing_periods_collection": "${FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION}",
  "firestore_openai_costs_collection": "${FIRESTORE_OPENAI_COSTS_COLLECTION}",
  "firestore_openai_cost_allocations_collection": "${FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION}",
  "firestore_openai_cost_review_cases_collection": "${FIRESTORE_OPENAI_COST_REVIEW_CASES_COLLECTION}",
  "firestore_openai_cost_adjustment_work_collection": "${FIRESTORE_OPENAI_COST_ADJUSTMENT_WORK_COLLECTION}",
  "firestore_bigquery_usage_outbox_collection": "${FIRESTORE_BIGQUERY_USAGE_OUTBOX_COLLECTION}"
}
EOF

# Importing another stack's resources makes a renamed configuration look like
# a deletion. Recovery imports are therefore explicitly opt-in.
if [ "${IMPORT_EXISTING_RESOURCES:-false}" = "true" ]; then
  bash "${ROOT_DIR}/scripts/import_existing_resources.sh"
fi

set +e
terraform plan -parallelism="${TERRAFORM_PARALLELISM}" -var-file="${TF_VARS_FILE}" -detailed-exitcode -out="${PLAN_FILE}"
PLAN_EXIT=$?
set -e

if [ "${PLAN_EXIT}" -eq 0 ]; then
  echo "No infrastructure changes to apply."
  terraform output
  exit 0
elif [ "${PLAN_EXIT}" -ne 2 ]; then
  exit "${PLAN_EXIT}"
fi

DESTRUCTIVE_ADDRESSES="$(terraform show -json "${PLAN_FILE}" | python3 -c '
import json
import sys

for resource in json.load(sys.stdin).get("resource_changes", []):
    if "delete" in resource.get("change", {}).get("actions", []):
        print(resource["address"])
')"

if [ -n "${DESTRUCTIVE_ADDRESSES}" ] && [ "${ALLOW_TERRAFORM_DELETES:-false}" != "true" ]; then
  echo "ERROR: Terraform plans to delete or replace the following resources:" >&2
  echo "${DESTRUCTIVE_ADDRESSES}" >&2
  echo "Refusing to apply. Verify TF_STATE_PREFIX and resource names. Set ALLOW_TERRAFORM_DELETES=true only for an intentional, reviewed deletion." >&2
  exit 1
fi

if [ "${TERRAFORM_AUTO_APPROVE:-false}" = "true" ]; then
  terraform apply -parallelism="${TERRAFORM_PARALLELISM}" -auto-approve "${PLAN_FILE}"
elif [ -t 0 ]; then
  read -r -p "Apply the reviewed Terraform plan above? Type 'yes' to continue: " APPLY_CONFIRMATION
  if [ "${APPLY_CONFIRMATION}" != "yes" ]; then
    echo "Terraform apply cancelled; no changes were applied. Temporary files will be cleaned up."
    exit 1
  fi
  terraform apply -parallelism="${TERRAFORM_PARALLELISM}" "${PLAN_FILE}"
else
  echo "ERROR: Refusing to apply a Terraform plan non-interactively without TERRAFORM_AUTO_APPROVE=true." >&2
  echo "Review the plan and rerun interactively, or set the explicit opt-in for an approved automation." >&2
  exit 1
fi
echo "================================================================="
echo " Middleware Deployed Successfully!"
echo "================================================================="
terraform output
