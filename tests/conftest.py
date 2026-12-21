import os
import tempfile
from pathlib import Path

os.environ["TOMATO_DB_PATH"] = str(Path(tempfile.mkdtemp(prefix="tomato-test-")) / "tomato.db")
os.environ["TOMATO_ADMIN_TOKEN"] = "test-admin-token"
os.environ["TOMATO_DEMO_KEY"] = "tomato-local-demo-key"
os.environ["TOMATO_ENABLE_EVAL_HOOKS"] = "1"
os.environ["TOMATO_ENV"] = "test"

import pytest
from fastapi.testclient import TestClient

from app import gateway, main
from app.main import app

ADMIN = {"X-Tomato-Admin-Token": "test-admin-token"}


def reset_orders():
    main.db.reset_mock_orders()


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        gateway.clear_runtime_state()
        main._hook_windows.clear()
        reset_orders()
        yield test_client
