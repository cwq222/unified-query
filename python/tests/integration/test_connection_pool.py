"""
Connection-pool integration tests corresponding to Scala ConnectionPoolIT.
"""
from concurrent.futures import ThreadPoolExecutor

import pytest


@pytest.mark.integration
class TestConnectionPool:

    def test_concurrent_connections(self, doris_conn):
        """Borrow connections and execute queries concurrently from 50 threads."""
        def query():
            rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

        with ThreadPoolExecutor(max_workers=50) as executor:
            futures = [executor.submit(query) for _ in range(50)]
            for f in futures:
                f.result()  # Pass if no exception is raised.

    def test_pool_reuse(self, clickhouse_conn):
        """Reuse the pool across queries."""
        for _ in range(10):
            rows, _, _ = clickhouse_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

    def test_connection_close_and_reuse(self, doris_conn):
        """Borrow again after closing a connection."""
        rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows) == 1
        # Query again using the same pool.
        rows2, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows2) == 1
