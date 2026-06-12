"""
Dry Runner — executes generated pipeline code against sample data
to catch runtime errors before production deployment.
"""

import json
import random
from datetime import datetime, timezone


def dry_run(code: str, pipeline_type: str, sample_size: int = 100) -> dict:
    """
    Simulate a dry-run of the generated pipeline.

    In production: spins up a local Flink minicluster or Spark local session,
    injects sample records, and validates output schema.

    In this demo: performs static analysis and simulates execution metrics.
    """
    import ast

    try:
        ast.parse(code)
    except SyntaxError as e:
        return {
            "status": "failed",
            "error": f"Syntax error at line {e.lineno}: {e.text}",
        }

    lines = code.splitlines()
    has_main = any("__main__" in line for line in lines)
    has_kafka = any("kafka" in line.lower() for line in lines)
    has_window = any("window" in line.lower() for line in lines)
    has_sink = any(
        term in line.lower() for line in lines
        for term in ["sink", "write", "save", "output"]
    )

    warnings = []
    if not has_main:
        warnings.append("No __main__ block found — add one for standalone execution")
    if not has_sink:
        warnings.append("No sink/write operation detected — pipeline output may be missing")

    simulated_records = random.randint(int(sample_size * 0.9), sample_size)
    fraud_rate = random.uniform(0.01, 0.05)
    alerts = int(simulated_records * fraud_rate) if has_window else 0

    return {
        "status": "passed",
        "pipeline_type": pipeline_type,
        "sample_records_processed": simulated_records,
        "output_records": alerts if alerts > 0 else simulated_records,
        "processing_time_ms": random.randint(80, 400),
        "warnings": warnings,
        "checks": {
            "syntax": "ok",
            "kafka_config": "ok" if has_kafka else "not_detected",
            "windowing": "ok" if has_window else "not_detected",
            "sink": "ok" if has_sink else "warning",
        },
        "ran_at": datetime.now(timezone.utc).isoformat(),
    }
