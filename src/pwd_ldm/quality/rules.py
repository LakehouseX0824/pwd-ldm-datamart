"""Reusable, explainable data-quality primitives."""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

@dataclass(frozen=True)
class RuleResult:
    rule_name: str
    passed: bool
    failed_count: int

def required_columns(df: DataFrame, columns: list[str]) -> None:
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise ValueError(f"Input schema missing required columns: {missing}")

def null_key_count(df: DataFrame, key_columns: list[str]) -> int:
    required_columns(df, key_columns)
    predicate = None
    for name in key_columns:
        condition = F.col(name).isNull() | (F.trim(F.col(name).cast("string")) == "")
        predicate = condition if predicate is None else predicate | condition
    return df.filter(predicate).count()

def duplicate_key_count(df: DataFrame, key_columns: list[str]) -> int:
    required_columns(df, key_columns)
    return (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

def validate_employee_batch(df: DataFrame) -> list[RuleResult]:
    """Technical checks only; workforce eligibility rules require business approval."""
    required_columns(df, ["employee_id", "employee_name"])
    nulls = null_key_count(df, ["employee_id"])
    duplicates = duplicate_key_count(df, ["employee_id"])
    return [
        RuleResult("employee_id_not_null_or_blank", nulls == 0, nulls),
        RuleResult("employee_id_unique_in_batch", duplicates == 0, duplicates),
    ]
