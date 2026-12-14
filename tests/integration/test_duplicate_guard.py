"""ING-1 against real Azurite: the source ETag lands in blob metadata and an
identical-content upload is not committed (no bronze write, nothing overwritten).

Skipped unless AZURITE_TEST_CONNECTION is set (same convention as
test_adls_store_azurite.py).
"""

from __future__ import annotations

import hashlib
import os
import uuid

import httpx
import pytest

from src.adls_store import AdlsDuplicateContentError, AdlsStore

pytestmark = pytest.mark.azurite

_CONN = os.environ.get("AZURITE_TEST_CONNECTION")
skip_without_azurite = pytest.mark.skipif(
    not _CONN, reason="AZURITE_TEST_CONNECTION not set"
)

BODY = b"a,b\n1,2\n"


def _http() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, content=BODY))
    )


@skip_without_azurite
@pytest.mark.asyncio
async def test_etag_recorded_and_identical_content_not_committed() -> None:
    container = f"test-dup-guard-{uuid.uuid4().hex[:8]}"
    key = f"pvdaq/site/data/{uuid.uuid4().hex}.csv"
    v1, v2 = "dup/x_v1.csv", "dup/x_v2.csv"
    async with AdlsStore("unused", container, connection_string=_CONN) as store:
        await store.stream_upload(
            "https://s/x", v1, key, http_client=_http(), source_etag="e1"
        )
        svc = await store._get_client()
        props = await svc.get_blob_client(container, v1).get_blob_properties()
        assert props.metadata["source_etag"] == "e1"

        with pytest.raises(AdlsDuplicateContentError):
            await store.stream_upload(
                "https://s/x",
                v2,
                key,
                http_client=_http(),
                skip_commit_if_sha256=hashlib.sha256(BODY).hexdigest(),
            )
        assert not await svc.get_blob_client(container, v2).exists()
        await svc.delete_container(container)
