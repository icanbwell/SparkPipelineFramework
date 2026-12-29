"""
Walk-termination tests for FhirReceiverProcessor.get_batch_results_paging_async.

The SDK follows next links inside one send call and yields each page. These tests fake that
send boundary, so no HTTP server is needed. Rows are synthetic.
"""

import logging
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Dict, List, Optional

import pytest

from spark_pipeline_framework.transformers.fhir_receiver.v2.fhir_receiver_processor import (
    FhirReceiverProcessor,
)
from spark_pipeline_framework.transformers.fhir_receiver.v2.structures.get_batch_error import (
    GetBatchError,
)
from spark_pipeline_framework.transformers.fhir_receiver.v2.structures.get_batch_result import (
    GetBatchResult,
)
from spark_pipeline_framework.transformers.fhir_receiver.v2.test.fhir_receiver_processor.get_fhir_receiver_parameters import (
    get_fhir_receiver_parameters,
)

NO_ID = "<no id>"  # row marker: a resource that has no id


@dataclass
class FakePage:
    rows: List[str]  # logical ids of the rows on this page
    next_url: Optional[str] = None
    status: int = 200
    url: str = "http://fhir-server/CareTeam"
    request_id: Optional[str] = None
    error_count: int = 0

    def get_response_text(self) -> str:
        return ""


@dataclass
class FakeCall:
    pages: List[FakePage]


def _run_walk(
    monkeypatch: pytest.MonkeyPatch,
    calls: List[FakeCall],
    page_size: Optional[int],
) -> Dict[str, Any]:
    sent_cursors: List[Optional[str]] = []
    call_iter = iter(calls)

    def fake_send(**kwargs: Any) -> AsyncGenerator[FakePage, None]:
        additional: Optional[List[str]] = kwargs["parameters"].additional_parameters
        cursor = next(
            (
                p.split("=", 1)[1]
                for p in (additional or [])
                if p.startswith("id:above")
            ),
            None,
        )
        sent_cursors.append(cursor)
        call = next(call_iter)

        async def gen() -> AsyncGenerator[FakePage, None]:
            for page in call.pages:
                yield page

        return gen()

    def fake_read(*, response: FakePage, **_: Any) -> GetBatchResult:
        return GetBatchResult(
            resources=[
                (
                    '{"resourceType": "CareTeam"}'
                    if r == NO_ID
                    else f'{{"id": "{r}", "resourceType": "CareTeam"}}'
                )
                for r in response.rows
            ],
            errors=[
                GetBatchError(
                    url=response.url,
                    status_code=response.status,
                    error_text="mid-stream error",
                    request_id=response.request_id,
                )
                for _ in range(response.error_count)
            ],
        )

    monkeypatch.setattr(FhirReceiverProcessor, "send_fhir_request_async", fake_send)
    monkeypatch.setattr(
        FhirReceiverProcessor, "read_resources_and_errors_from_response", fake_read
    )
    return {"sent_cursors": sent_cursors}


async def _collect(page_size: Optional[int]) -> List[str]:
    rows: List[str] = []
    async for result in FhirReceiverProcessor.get_batch_results_paging_async(
        last_updated_after=None,
        last_updated_before=None,
        limit=None,
        page_size=page_size,
        parameters=get_fhir_receiver_parameters(),
        server_url="http://fhir-server",
    ):
        for r in result.resources:
            rows.append(r)
    return rows


def _ids(rows: List[str]) -> List[str]:
    return [row.split('"id": "')[1].split('"')[0] for row in rows]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario, calls, page_size, expected_ids, expected_sends",
    [
        pytest.param(
            "new shape: full page with next link, then short final page with no next link; the id:above probe returns nothing",
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"
                        ),
                        FakePage(rows=["c"]),
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            2,
            ["a", "b", "c"],
            2,
            id="new-shape-short-final-page-ends-on-empty-probe",
        ),
        pytest.param(
            "old shape: short final page still has a next link, then empty 200",
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"
                        ),
                        FakePage(rows=["c"], next_url="http://fhir-server/x?_uuid=c"),
                        FakePage(rows=[]),
                    ]
                ),
            ],
            2,
            ["a", "b", "c"],
            1,
            id="old-shape-empty-page-stops",
        ),
        pytest.param(
            "legacy server, no next links at all: id:above fallback still walks",
            [
                FakeCall(pages=[FakePage(rows=["a", "b"])]),
                FakeCall(pages=[FakePage(rows=["c"])]),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            2,
            ["a", "b", "c"],
            3,
            id="legacy-fallback-unchanged",
        ),
        pytest.param(
            "page_size unknown: short final page without next link uses the fallback",
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"
                        ),
                        FakePage(rows=["c"]),
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            None,
            ["a", "b", "c"],
            2,
            id="no-page-size-falls-back",
        ),
        pytest.param(
            "cycle: fallback cursor repeats, so the repeated page is not appended",
            [
                FakeCall(pages=[FakePage(rows=["a", "b"])]),
                FakeCall(pages=[FakePage(rows=["a", "b"])]),
            ],
            2,
            ["a", "b"],
            2,
            id="repeated-cursor-stops-and-drops-page",
        ),
        pytest.param(
            "short page in the middle that still has a next link does not stop the walk",
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"
                        ),
                        FakePage(rows=["c"], next_url="http://fhir-server/x?_uuid=c"),
                        FakePage(rows=["d"]),
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            2,
            ["a", "b", "c", "d"],
            2,
            id="short-middle-page-with-next-link-continues",
        ),
        pytest.param(
            "full page with no next link is not short: restarts with id:above from its last row",
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"
                        ),
                        FakePage(rows=["c", "d"]),
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            2,
            ["a", "b", "c", "d"],
            2,
            id="full-page-no-next-link-restarts-with-cursor",
        ),
    ],
)
async def test_paging_walk_terminates_and_keeps_every_row(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    calls: List[FakeCall],
    page_size: Optional[int],
    expected_ids: List[str],
    expected_sends: int,
) -> None:
    state = _run_walk(monkeypatch, calls, page_size)
    rows = await _collect(page_size)

    assert _ids(rows) == expected_ids, scenario
    assert len(state["sent_cursors"]) == expected_sends, scenario


@pytest.mark.asyncio
async def test_repeated_cursor_logs_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    calls = [
        FakeCall(pages=[FakePage(rows=["a", "b"])]),
        FakeCall(pages=[FakePage(rows=["a", "b"])]),
    ]
    _run_walk(monkeypatch, calls, page_size=2)

    with caplog.at_level(logging.WARNING):
        rows = await _collect(page_size=2)

    warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING
        and "id:above cursor already used on this walk" in r.getMessage()
    ]
    assert _ids(rows) == ["a", "b"]
    assert len(warnings) == 1
    assert "page 2" in warnings[0].getMessage()


@pytest.mark.asyncio
async def test_short_page_with_error_and_no_next_link_restarts_with_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A short page that carries an error and no next link is not proof the server ran out of rows."""
    calls = [
        FakeCall(
            pages=[
                FakePage(rows=["a", "b"], next_url="http://fhir-server/x?_uuid=b"),
                FakePage(rows=["c"], error_count=1),
            ]
        ),
        FakeCall(
            pages=[
                FakePage(rows=["d", "e"], next_url="http://fhir-server/x?_uuid=e"),
                FakePage(rows=["f"]),
            ]
        ),
        FakeCall(pages=[FakePage(rows=[])]),
    ]
    state = _run_walk(monkeypatch, calls, 2)
    rows = await _collect(2)

    assert _ids(rows) == ["a", "b", "c", "d", "e", "f"]
    assert state["sent_cursors"] == [None, "c", "f"]


@pytest.mark.asyncio
async def test_last_resource_without_id_does_not_send_an_id_above_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page whose last resource has no id gives no cursor to send, so the walk must not invent one."""
    calls = [
        FakeCall(pages=[FakePage(rows=["a", NO_ID])]),
        FakeCall(pages=[FakePage(rows=[])]),
    ]
    state = _run_walk(monkeypatch, calls, 2)
    rows = await _collect(2)
    assert len(rows) == 2
    assert state["sent_cursors"] == [None, None]
