#!/usr/bin/env python3
"""Scale the Compose Celery workers using Airflow task-instance demand."""

from __future__ import annotations

import argparse
import logging
import math
import subprocess
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TASK_COUNTS_SQL = """
SELECT
    COUNT(*) FILTER (WHERE state = 'queued'),
    COUNT(*) FILTER (WHERE state = 'running')
FROM task_instance
WHERE state IN ('queued', 'running');
"""
logger = logging.getLogger("airflow_autoscaler")


def desired_worker_count(
    demand: int, concurrency: int, minimum: int, maximum: int
) -> int:
    if demand < 0:
        raise ValueError("A demanda não pode ser negativa.")
    if concurrency < 1:
        raise ValueError("A concorrência por worker deve ser positiva.")
    if minimum < 1 or maximum < minimum:
        raise ValueError("Limites de workers inválidos.")
    return max(minimum, min(maximum, math.ceil(demand / concurrency)))


def compose(*arguments: str) -> str:
    result = subprocess.run(
        ["docker", "compose", *arguments],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def task_counts() -> tuple[int, int]:
    result = compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-X",
        "-q",
        "-t",
        "-A",
        "-F",
        ",",
        "-U",
        "airflow",
        "-d",
        "airflow",
        "-c",
        TASK_COUNTS_SQL,
    )
    queued, running = (int(value) for value in result.split(","))
    return queued, running


def running_worker_count() -> int:
    output = compose("ps", "-q", "airflow-worker")
    return len(output.splitlines()) if output else 0


def scale_workers(count: int) -> None:
    compose(
        "up",
        "--detach",
        "--no-deps",
        "--scale",
        f"airflow-worker={count}",
        "airflow-worker",
    )


def cycle(
    minimum: int,
    maximum: int,
    concurrency: int,
    cooldown: float,
    low_demand_since: float | None,
    now: float,
) -> float | None:
    queued, running = task_counts()
    current = running_worker_count()
    demand = queued + running
    desired = desired_worker_count(demand, concurrency, minimum, maximum)

    if desired > current:
        logger.info(
            "Aumentando workers de %d para %d (queued=%d, running=%d).",
            current,
            desired,
            queued,
            running,
        )
        scale_workers(desired)
        return None

    if current > desired and queued == 0 and running == 0:
        if low_demand_since is None:
            return now
        if now - low_demand_since >= cooldown:
            target = max(desired, current - 1)
            logger.info(
                "Reduzindo workers de %d para %d após demanda menor sustentada.",
                current,
                target,
            )
            scale_workers(target)
            return now
        return low_demand_since

    return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--min-workers", type=int, default=1)
    parser.add_argument("--max-workers", type=int, default=5)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--interval", type=float, default=10)
    parser.add_argument("--cooldown", type=float, default=60)
    parser.add_argument("--once", action="store_true", help="Executa um único ciclo.")
    args = parser.parse_args()
    desired_worker_count(0, args.concurrency, args.min_workers, args.max_workers)
    if args.interval <= 0 or args.cooldown < 0:
        parser.error("interval deve ser positivo e cooldown não pode ser negativo.")
    return args


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    low_demand_since = None

    while True:
        low_demand_since = cycle(
            args.min_workers,
            args.max_workers,
            args.concurrency,
            args.cooldown,
            low_demand_since,
            time.monotonic(),
        )
        if args.once:
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
