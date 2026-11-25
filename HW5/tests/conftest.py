import os

import clickhouse_connect
import pytest

PRODUCER_URL = os.environ.get("PRODUCER_URL", "http://localhost:8080")


@pytest.fixture(scope="session")
def ch():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        username="default",
        password="clickhouse",
    )
