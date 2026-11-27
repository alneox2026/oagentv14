#!/usr/bin/env python3
"""Exercise daily allocation materialization and shard draining on Firestore Emulator.

This benchmark never accesses real wallets and refuses to run without the
Firestore Emulator. It measures work-queue throughput, not OpenAI API or the
upstream daily ledger scan; use Cloud Run canaries for production latency.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any


class NoWalletWrites:
    def prepare_component_settlements(
        self,
        *,
        billing_subject_id: str,
        owner_uid: str,
        project_id: str,
        day_start: datetime,
        component_settlements: dict[str, dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        return component_settlements

    def apply_sync(self, **_: Any) -> SimpleNamespace:
        return SimpleNamespace(
            failed_components=(),
            charged_nanos=1,
            debt_added_nanos=0,
            refunded_nanos=0,
        )


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--customers", type=int, default=10_000)
    parser.add_argument("--shards", type=int, default=32)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--max-rounds", type=int, default=10_000)
    parser.add_argument("--project-id", default="demo-openai-billing-load")
    parser.add_argument("--collection", default=None)
    return parser.parse_args()


def main() -> int:
    args = _arguments()
    if not os.getenv("FIRESTORE_EMULATOR_HOST"):
        print("Refusing to run: FIRESTORE_EMULATOR_HOST is not set.", file=sys.stderr)
        return 2
    if args.customers < 1 or not 1 <= args.shards <= 128:
        print("customers must be positive and shards must be between 1 and 128.", file=sys.stderr)
        return 2
    if not 1 <= args.batch_size <= 500 or not 1 <= args.concurrency <= 32:
        print("batch-size must be 1..500 and concurrency must be 1..32.", file=sys.stderr)
        return 2

    collection = args.collection or f"loadtest_openai_adjust_{uuid.uuid4().hex[:12]}"
    os.environ["GOOGLE_CLOUD_PROJECT"] = args.project_id
    os.environ["FIRESTORE_OPENAI_COST_ADJUSTMENT_WORK_COLLECTION"] = collection
    os.environ["OPENAI_COST_ADJUSTMENT_SHARD_COUNT"] = str(args.shards)
    os.environ["OPENAI_COST_ADJUSTMENT_BATCH_SIZE"] = str(args.batch_size)
    os.environ["OPENAI_COST_ADJUSTMENT_CONCURRENCY"] = str(args.concurrency)
    os.environ["OPENAI_COST_ALLOCATION_ENABLED"] = "true"

    repo_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(repo_root))
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import firestore
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )

    firestore_client = firestore.Client(
        project=args.project_id,
        credentials=AnonymousCredentials(),
    )
    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: firestore_client,
        wallet_adjustment_service=NoWalletWrites(),  # type: ignore[arg-type]
    )
    now = datetime.now(timezone.utc)
    rows_per_customer = {
        "synthetic:model-input": {
            "provider_actual_cost_nanos": 100,
            "provisional_assessed_cost_nanos": 90,
            "allocation_evidence": [
                {
                    "weight_kind": "input_uncached_tokens",
                    "container_size": None,
                    "provider_row_index": 0,
                    "customer_weight": 1,
                    "customer_weight_total": args.customers,
                    "allocation_basis": "benchmark_equal_customer_weight",
                    "allocated_cost_nanos": 100,
                }
            ],
        }
    }

    def customer_rows():
        for index in range(args.customers):
            subject_id = f"benchmark-user-{index:09d}"
            yield subject_id, {"owner_uid": subject_id}, rows_per_customer

    started = time.perf_counter()
    materialize_result = queue.materialize_day_pages(
        project_id=args.project_id,
        day_start=now.replace(hour=0, minute=0, second=0, microsecond=0),
        customer_rows=customer_rows(),
    )
    materialize_seconds = time.perf_counter() - started

    completed = failed = invocations = 0
    round_seconds: list[float] = []
    shard_ids = list(range(args.shards))
    for _round in range(args.max_rounds):
        round_started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=args.shards) as executor:
            futures = {
                executor.submit(queue.drain_shard, shard_id=shard): shard
                for shard in shard_ids
            }
            round_completed = 0
            for future in as_completed(futures):
                result = future.result()
                completed += result["completed_count"]
                failed += result["failed_count"]
                invocations += 1
                round_completed += result["completed_count"]
        round_seconds.append(time.perf_counter() - round_started)
        if failed:
            break
        if round_completed == 0:
            break
    drain_seconds = sum(round_seconds)
    elapsed = time.perf_counter() - started
    print(
        "\n".join(
            (
                "Firestore Emulator OpenAI adjustment queue benchmark",
                f"customers={args.customers} shards={args.shards} batch_size={args.batch_size} concurrency={args.concurrency}",
                f"collection={collection}",
                f"materialization_seconds={materialize_seconds:.3f}",
                f"drain_shard_invocations={invocations} completed={completed} failed={failed}",
                f"drain_seconds={drain_seconds:.3f} drain_completed_per_second={completed / max(drain_seconds, 0.001):.1f}",
                f"elapsed_seconds={elapsed:.3f} completed_per_second={completed / max(elapsed, 0.001):.1f}",
                f"rounds={len(round_seconds)} mean_shard_round_seconds={sum(round_seconds) / max(1, len(round_seconds)):.3f} max_shard_round_seconds={max(round_seconds, default=0):.3f}",
                "wallet_writes=0; emulator results are not production Firestore SLOs",
            )
        )
    )
    return 1 if failed or completed != args.customers else 0


if __name__ == "__main__":
    raise SystemExit(main())
