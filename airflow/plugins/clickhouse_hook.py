"""
Custom Airflow Hook for ClickHouse HTTP API.
Communicates with ClickHouse via its HTTP interface using requests.
"""

import logging
from typing import Any, List, Optional, Sequence, Tuple

import requests
from airflow.hooks.base import BaseHook

log = logging.getLogger(__name__)


class ClickHouseHook(BaseHook):
    """
    Airflow hook for interacting with ClickHouse via the HTTP API.

    Uses ClickHouse's native HTTP interface (default port 8123).
    Supports query execution, record retrieval, and bulk row insertion.

    :param conn_id: Airflow connection ID pointing to a ClickHouse connection.
    :param database: Target ClickHouse database name.
    """

    conn_type = "clickhouse"
    conn_name_attr = "clickhouse_conn_id"
    default_conn_name = "clickhouse_default"
    hook_name = "ClickHouse"

    def __init__(
        self,
        conn_id: str = "clickhouse_default",
        database: str = "powerconnect",
    ) -> None:
        super().__init__()
        self.conn_id = conn_id
        self.database = database
        self._base_url: Optional[str] = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_conn_params(self) -> Tuple[str, int, Optional[str], Optional[str]]:
        """Retrieve host, port, login, and password from the Airflow connection."""
        conn = self.get_connection(self.conn_id)
        host = conn.host or "localhost"
        port = int(conn.port) if conn.port else 8123
        login = conn.login or "default"
        password = conn.password or ""
        return host, port, login, password

    def _build_url(self) -> str:
        host, port, _, _ = self._get_conn_params()
        return f"http://{host}:{port}/"

    def _request_params(self) -> dict:
        return {"database": self.database}

    def _auth(self) -> Optional[Tuple[str, str]]:
        _, _, login, password = self._get_conn_params()
        if login:
            return (login, password or "")
        return None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def execute_query(self, sql: str) -> requests.Response:
        """
        Execute an arbitrary SQL statement against ClickHouse.

        Sends a POST request with the SQL body to the ClickHouse HTTP
        endpoint.  Raises on HTTP errors.

        :param sql: SQL statement to execute.
        :returns: requests.Response object.
        """
        url = self._build_url()
        params = self._request_params()
        auth = self._auth()

        log.info("Executing ClickHouse query against %s (db=%s): %.200s", url, self.database, sql)

        try:
            response = requests.post(
                url,
                data=sql.encode("utf-8"),
                params=params,
                auth=auth,
                timeout=60,
            )
            response.raise_for_status()
            log.debug("ClickHouse response status: %s", response.status_code)
            return response
        except requests.exceptions.ConnectionError as exc:
            log.error("Could not connect to ClickHouse at %s: %s", url, exc)
            raise
        except requests.exceptions.Timeout as exc:
            log.error("Request to ClickHouse timed out: %s", exc)
            raise
        except requests.exceptions.HTTPError as exc:
            log.error(
                "ClickHouse returned HTTP %s: %s",
                exc.response.status_code,
                exc.response.text[:500],
            )
            raise

    def get_records(self, sql: str) -> List[List[str]]:
        """
        Execute a SELECT query and return rows parsed from TabSeparated output.

        ClickHouse returns rows as tab-separated lines.  Each row is
        returned as a list of string values.

        :param sql: SELECT statement to execute.
        :returns: List of rows, where each row is a list of string values.
        """
        # Force TabSeparated format so we can parse reliably
        formatted_sql = sql.rstrip().rstrip(";")
        query_with_format = f"{formatted_sql} FORMAT TabSeparated"

        response = self.execute_query(query_with_format)
        raw = response.text.strip()

        if not raw:
            log.info("Query returned no rows.")
            return []

        rows: List[List[str]] = []
        for line in raw.splitlines():
            if line:
                rows.append(line.split("\t"))

        log.info("get_records returned %d row(s).", len(rows))
        return rows

    def insert_rows(
        self,
        table: str,
        rows: Sequence[Sequence[Any]],
        column_names: Optional[Sequence[str]] = None,
    ) -> None:
        """
        Insert rows into a ClickHouse table using VALUES format.

        :param table: Fully qualified or simple table name (e.g. ``dim_meters``).
        :param rows: Iterable of row tuples/lists to insert.
        :param column_names: Optional list of column names.  When provided,
            they are included in the INSERT statement so column order is
            explicit.
        """
        if not rows:
            log.info("insert_rows called with empty rows — nothing to insert.")
            return

        def _format_value(v: Any) -> str:
            if v is None:
                return "NULL"
            if isinstance(v, bool):
                return "1" if v else "0"
            if isinstance(v, (int, float)):
                return str(v)
            # Escape single quotes inside string values
            escaped = str(v).replace("'", "\\'")
            return f"'{escaped}'"

        value_clauses = []
        for row in rows:
            formatted = ", ".join(_format_value(cell) for cell in row)
            value_clauses.append(f"({formatted})")

        columns_fragment = ""
        if column_names:
            cols = ", ".join(column_names)
            columns_fragment = f" ({cols})"

        sql = (
            f"INSERT INTO {table}{columns_fragment} VALUES "
            + ", ".join(value_clauses)
        )

        log.info(
            "Inserting %d row(s) into %s.%s.",
            len(rows),
            self.database,
            table,
        )
        self.execute_query(sql)
        log.info("Insert completed successfully.")
