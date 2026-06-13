"""
dag_data_quality.py
Weekly data quality checks against ClickHouse.
Schedule: Sunday 03:00 UTC.
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException

log = logging.getLogger(__name__)

CLICKHOUSE_URL = "http://clickhouse:8123/"
CLICKHOUSE_DB = "powerconnect"

# Minimum expected readings per meter per day (used as threshold baseline).
# Sourced dynamically from ClickHouse count(distinct meter_id).
MIN_READINGS_PER_METER_PER_DAY = 80

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2025, 1, 1),
}


# ---------------------------------------------------------------------------
# Shared helper
# ---------------------------------------------------------------------------

def _ch_query(sql: str) -> list[list[str]]:
    """Execute a ClickHouse HTTP query; return rows as list-of-list-of-strings."""
    import requests

    formatted = sql.rstrip().rstrip(";") + " FORMAT TabSeparated"
    response = requests.post(
        CLICKHOUSE_URL,
        data=formatted.encode("utf-8"),
        params={"database": CLICKHOUSE_DB},
        timeout=60,
    )
    response.raise_for_status()
    raw = response.text.strip()
    if not raw:
        return []
    return [line.split("\t") for line in raw.splitlines() if line]


def _ch_execute(sql: str) -> None:
    """Execute a non-SELECT ClickHouse statement (DDL/INSERT)."""
    import requests

    response = requests.post(
        CLICKHOUSE_URL,
        data=sql.encode("utf-8"),
        params={"database": CLICKHOUSE_DB},
        timeout=60,
    )
    response.raise_for_status()


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="powerconnect_data_quality",
    default_args=default_args,
    schedule_interval="0 3 * * 0",
    catchup=False,
    description="Weekly data quality checks on ClickHouse fact tables",
    tags=["powerconnect", "data-quality"],
) as dag:

    # -----------------------------------------------------------------------
    # Task 1: row counts per day over last 7 days
    # -----------------------------------------------------------------------
    @task(task_id="check_row_counts")
    def check_row_counts(ds: str) -> dict:
        """
        Warn if any day in the last 7 days has fewer than
        (distinct_meter_count * MIN_READINGS_PER_METER_PER_DAY) rows.
        """
        # Determine expected threshold from live meter count
        meter_rows = _ch_query("SELECT count() FROM powerconnect.dim_meters")
        distinct_meters = int(meter_rows[0][0]) if meter_rows else 0
        threshold = distinct_meters * MIN_READINGS_PER_METER_PER_DAY
        log.info(
            "Distinct meters=%d  threshold=%d readings/day", distinct_meters, threshold
        )

        sql = """
            SELECT
                toDate(device_timestamp) AS day,
                count()                  AS row_count
            FROM powerconnect.fact_meter_readings
            WHERE toDate(device_timestamp) >= today() - 7
            GROUP BY day
            ORDER BY day
        """
        rows = _ch_query(sql)
        issues = []
        for row in rows:
            day, count = row[0], int(row[1])
            if count < threshold:
                issues.append(f"day={day} count={count} (threshold={threshold})")

        if issues:
            log.warning("check_row_counts: low row counts detected: %s", issues)
        else:
            log.info("check_row_counts: all days meet the threshold.")

        return {"check": "row_counts", "issues": issues, "threshold": threshold}

    # -----------------------------------------------------------------------
    # Task 2: NULL/zero ratios on voltage and power_w
    # -----------------------------------------------------------------------
    @task(task_id="check_null_ratios")
    def check_null_ratios() -> dict:
        """
        Fail (raise AirflowException) if NULL or zero ratio on voltage or
        power_w exceeds 5 % over the last 7 days.
        """
        sql = """
            SELECT
                countIf(voltage IS NULL OR voltage = 0)   AS null_voltage,
                countIf(power_w IS NULL OR power_w = 0)   AS null_power,
                count()                                   AS total
            FROM powerconnect.fact_meter_readings
            WHERE toDate(device_timestamp) >= today() - 7
        """
        rows = _ch_query(sql)
        if not rows or not rows[0]:
            log.warning("check_null_ratios: no data returned; skipping.")
            return {"check": "null_ratios", "status": "no_data"}

        null_voltage, null_power, total = (
            int(rows[0][0]),
            int(rows[0][1]),
            int(rows[0][2]),
        )

        if total == 0:
            log.warning("check_null_ratios: total=0; nothing to check.")
            return {"check": "null_ratios", "status": "no_data"}

        ratio_voltage = null_voltage / total
        ratio_power = null_power / total

        log.info(
            "null_voltage=%.4f  null_power=%.4f  total=%d",
            ratio_voltage,
            ratio_power,
            total,
        )

        failures = []
        if ratio_voltage > 0.05:
            failures.append(f"voltage null/zero ratio={ratio_voltage:.4f} > 5%")
        if ratio_power > 0.05:
            failures.append(f"power_w null/zero ratio={ratio_power:.4f} > 5%")

        if failures:
            raise AirflowException(
                "check_null_ratios FAILED: " + "; ".join(failures)
            )

        log.info("check_null_ratios: PASSED.")
        return {
            "check": "null_ratios",
            "status": "passed",
            "ratio_voltage": ratio_voltage,
            "ratio_power": ratio_power,
        }

    # -----------------------------------------------------------------------
    # Task 3: duplicate (meter_id, device_timestamp) pairs
    # -----------------------------------------------------------------------
    @task(task_id="check_duplicates")
    def check_duplicates() -> dict:
        """
        Warn if any (meter_id, device_timestamp) pair has more than one row.
        """
        sql = """
            SELECT
                meter_id,
                device_timestamp,
                count() AS cnt
            FROM powerconnect.fact_meter_readings
            WHERE toDate(device_timestamp) >= today() - 7
            GROUP BY meter_id, device_timestamp
            HAVING cnt > 1
            LIMIT 20
        """
        rows = _ch_query(sql)

        if rows:
            log.warning(
                "check_duplicates: %d duplicate (meter_id, device_timestamp) pair(s) found "
                "(showing up to 20): %s",
                len(rows),
                rows,
            )
        else:
            log.info("check_duplicates: no duplicates found.")

        return {
            "check": "duplicates",
            "duplicate_pairs_found": len(rows),
            "samples": rows[:5],
        }

    # -----------------------------------------------------------------------
    # Task 4: anomaly candidate rate
    # -----------------------------------------------------------------------
    @task(task_id="check_anomaly_rate")
    def check_anomaly_rate() -> dict:
        """Warn if is_anomaly_cand rate exceeds 10% over the last 7 days."""
        sql = """
            SELECT
                countIf(is_anomaly_cand = 1) AS anomaly_count,
                count()                       AS total
            FROM powerconnect.fact_meter_readings
            WHERE toDate(device_timestamp) >= today() - 7
        """
        rows = _ch_query(sql)
        if not rows or not rows[0]:
            log.warning("check_anomaly_rate: no data returned; skipping.")
            return {"check": "anomaly_rate", "status": "no_data"}

        anomaly_count, total = int(rows[0][0]), int(rows[0][1])
        rate = anomaly_count / total if total > 0 else 0.0

        log.info(
            "check_anomaly_rate: anomaly_count=%d  total=%d  rate=%.4f",
            anomaly_count,
            total,
            rate,
        )

        if rate > 0.10:
            log.warning(
                "check_anomaly_rate: anomaly rate=%.4f exceeds 10%% threshold!", rate
            )
        else:
            log.info("check_anomaly_rate: anomaly rate=%.4f is within threshold.", rate)

        return {
            "check": "anomaly_rate",
            "rate": rate,
            "anomaly_count": anomaly_count,
            "total": total,
        }

    # -----------------------------------------------------------------------
    # Task 5: write DQ results to ClickHouse
    # -----------------------------------------------------------------------
    @task(task_id="write_dq_results")
    def write_dq_results(
        ds: str,
        row_counts_result: dict,
        null_ratios_result: dict,
        duplicates_result: dict,
        anomaly_rate_result: dict,
    ) -> None:
        """
        Create fact_dq_results if absent, then insert one row per check.
        """
        # Ensure target table exists
        ddl = """
            CREATE TABLE IF NOT EXISTS powerconnect.fact_dq_results
            (
                check_name  String,
                check_date  Date,
                status      String,
                metric      Float64,
                message     String
            )
            ENGINE = MergeTree()
            ORDER BY (check_date, check_name)
        """
        _ch_execute(ddl)

        # Build summary rows
        check_date = ds  # YYYY-MM-DD string; ClickHouse accepts ISO dates

        def _escape(s: str) -> str:
            return str(s).replace("'", "\\'")

        rows_to_insert = [
            # row_counts
            (
                "row_counts",
                check_date,
                "warn" if row_counts_result.get("issues") else "passed",
                float(row_counts_result.get("threshold", 0)),
                _escape(str(row_counts_result.get("issues", []))),
            ),
            # null_ratios
            (
                "null_ratios",
                check_date,
                null_ratios_result.get("status", "passed"),
                float(null_ratios_result.get("ratio_voltage", 0.0)),
                f"voltage_ratio={null_ratios_result.get('ratio_voltage', 0):.4f} "
                f"power_ratio={null_ratios_result.get('ratio_power', 0):.4f}",
            ),
            # duplicates
            (
                "duplicates",
                check_date,
                "warn" if duplicates_result.get("duplicate_pairs_found", 0) > 0 else "passed",
                float(duplicates_result.get("duplicate_pairs_found", 0)),
                _escape(f"duplicate_pairs={duplicates_result.get('duplicate_pairs_found', 0)}"),
            ),
            # anomaly_rate
            (
                "anomaly_rate",
                check_date,
                "warn" if anomaly_rate_result.get("rate", 0) > 0.10 else "passed",
                float(anomaly_rate_result.get("rate", 0.0)),
                _escape(
                    f"rate={anomaly_rate_result.get('rate', 0):.4f} "
                    f"anomaly_count={anomaly_rate_result.get('anomaly_count', 0)}"
                ),
            ),
        ]

        values_clauses = ", ".join(
            f"('{r[0]}', '{r[1]}', '{r[2]}', {r[3]}, '{r[4]}')"
            for r in rows_to_insert
        )
        insert_sql = (
            "INSERT INTO powerconnect.fact_dq_results "
            "(check_name, check_date, status, metric, message) VALUES "
            + values_clauses
        )
        _ch_execute(insert_sql)
        log.info(
            "write_dq_results: inserted %d DQ result rows for date=%s.",
            len(rows_to_insert),
            check_date,
        )

    # -----------------------------------------------------------------------
    # Wire up
    # -----------------------------------------------------------------------
    rc = check_row_counts()
    nr = check_null_ratios()
    dup = check_duplicates()
    ar = check_anomaly_rate()

    write_dq_results(
        row_counts_result=rc,
        null_ratios_result=nr,
        duplicates_result=dup,
        anomaly_rate_result=ar,
    )
