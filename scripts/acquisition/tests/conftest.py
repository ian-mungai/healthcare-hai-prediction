from __future__ import annotations

import pytest

from scripts.acquisition import s3_store

# The data key of the synthetic stack: every writer names it (owner decision B, Dec 15 2026) and refuses to write without it.
SYNTHETIC_DATA_KEY = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"


@pytest.fixture(autouse=True)
def synthetic_collection_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATA_KEY_ARN", SYNTHETIC_DATA_KEY)
    monkeypatch.setattr(
        s3_store,
        "load_routes",
        lambda registry: {
            source["source_id"]: {"publisher": "example_publisher", "collection": "example_collection", "layout_sha256": "a" * 64}
            for source in registry["sources"]
        },
    )
