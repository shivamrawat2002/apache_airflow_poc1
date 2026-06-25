"""
order_db_hook.py — Custom Airflow Hook for the Order SQLite database.
Extends BaseHook to integrate with Airflow's connection management.
"""

from airflow.hooks.base import BaseHook
import sqlite3
import logging
import os

logger = logging.getLogger(__name__)

DB_PATH = "/opt/airflow/data/orders.db"


class OrderDatabaseHook(BaseHook):
    """
    Custom Airflow Hook that provides a SQLite connection
    to the order state database.

    Usage in a task:
        hook = OrderDatabaseHook()
        conn = hook.get_conn()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM orders")
    """

    conn_name_attr = "order_db_conn_id"
    default_conn_name = "order_db_default"
    conn_type = "order_db"
    hook_name = "Order Database (SQLite)"

    def __init__(self, db_path: str = DB_PATH):
        super().__init__()
        self.db_path = db_path

    def get_conn(self) -> sqlite3.Connection:
        """
        Returns a live SQLite connection.
        """
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        logger.info(f"Opened SQLite connection to {self.db_path}")
        return conn

    def run_query(self, sql: str, parameters: tuple = ()) -> list:
        """
        Runs a SELECT query and returns all rows as dicts.
        """
        conn = self.get_conn()
        cursor = conn.cursor()
        cursor.execute(sql, parameters)
        rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        return rows

    def execute(self, sql: str, parameters: tuple = ()):
        """
        Runs a write query (INSERT/UPDATE/DELETE).
        """
        conn = self.get_conn()
        cursor = conn.cursor()
        cursor.execute(sql, parameters)
        conn.commit()
        conn.close()

    def get_order_count(self) -> int:
        """
        Returns total number of orders in the database.
        """
        rows = self.run_query("SELECT COUNT(*) as cnt FROM orders")
        return rows[0]["cnt"] if rows else 0

    def get_orders_by_status(self, status: str) -> list:
        """
        Returns all orders matching a given status.
        """
        return self.run_query(
            "SELECT * FROM orders WHERE status = ?", (status,)
        )
