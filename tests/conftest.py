from __future__ import annotations

import os

# Must be set before app.security is imported anywhere, since it reads the
# env var once at module load time.
os.environ.setdefault("ALLOW_LOCAL_CALLBACKS", "1")

import pytest
from fastapi.testclient import TestClient

from app import db
from app.main import app


@pytest.fixture()
def client(tmp_path, monkeypatch):
    """A TestClient wired to a fresh, throwaway SQLite file per test.

    Runs the app's real lifespan (init_db + worker pool start/stop), so
    async requests are actually processed by real background workers, not
    mocked out.
    """
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "test.db"))
    with TestClient(app) as c:
        yield c
