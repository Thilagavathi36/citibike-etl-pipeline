"""Check rows against simple rules, and separate good rows from bad rows.

A rule is (name, SQL condition, action).
- "quarantine": a row that fails is moved out of silver
- "warn": a row that fails stays in silver, but we count it in the log
"""
from pyspark.sql import Window
from pyspark.sql import functions as F


def keep_raw_copy(df):
    """Save the original row as JSON, so a bad row can be studied later."""
    return df.withColumn("raw_record", F.to_json(F.struct("*")))


def number_copies(df, keys):
    """Give 1 to the first row of each key, 2 to its first duplicate, and so on."""
    window = Window.partitionBy(*keys).orderBy("source_file", "loaded_at")
    return df.withColumn("copy_number", F.row_number().over(window))


def check_rows(df, rules):
    """Add a list of the rules that each row failed."""
    def failed(action):
        # If a condition gives NULL, we treat it as failed
        return F.array_compact(F.array(*[
            F.when(~F.coalesce(F.expr(condition), F.lit(False)), F.lit(name))
            for name, condition, rule_action in rules if rule_action == action
        ] or [F.lit(None).cast("string")]))

    return df.withColumn("failed_rules", failed("quarantine")).withColumn(
        "warnings", failed("warn")
    )


def good_rows(checked):
    return checked.where(F.size("failed_rules") == 0).drop(
        "raw_record", "copy_number", "failed_rules", "warnings"
    )


def bad_rows(checked, table, run_id):
    return checked.where(F.size("failed_rules") > 0).select(
        F.lit(run_id).alias("run_id"),
        F.lit(table).alias("table_name"),
        "failed_rules",
        "raw_record",
        "source_file",
        F.current_timestamp().alias("quarantined_at"),
    )


def count_failures(checked, rules):
    """Return the total rows, the good rows and the failed rows for each rule."""
    counts = [
        F.count(F.when(
            F.array_contains("failed_rules", name) | F.array_contains("warnings", name), 1
        )).alias(name)
        for name, _, _ in rules
    ]
    good = F.count(F.when(F.size("failed_rules") == 0, 1)).alias("good_rows")
    return checked.agg(F.count(F.lit(1)).alias("total_rows"), good, *counts).first().asDict()


def log_rows(counts, rules, table, run_id):
    """Make one line for the DQ log for each rule."""
    lines = []
    for name, _, action in rules:
        failed = counts[name]
        status = "PASS" if failed == 0 else ("WARN" if action == "warn" else "FAIL")
        lines.append((run_id, table, name, status, counts["total_rows"], failed))
    return lines
