"""
Walk-termination tests for FhirReceiverProcessor.get_batch_results_paging_async.

The SDK follows next links inside one send call and yields each page. These tests fake that
send boundary, so no HTTP server is needed. Rows are synthetic.
"""

import json
import logging
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Dict, List, Optional, Union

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
from spark_pipeline_framework.utilities.fhir_helpers.fhir_paging_guard import (
    UUID_IDENTIFIER_SYSTEM,
)

NO_ID = "<no id>"  # row marker: a resource that has no id


@dataclass
class FakePage:
    # logical ids of the rows on this page; a dict is a whole resource (to carry an identifier)
    rows: List[Union[str, Dict[str, Any]]]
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
                    json.dumps(r)
                    if isinstance(r, dict)
                    else (
                        '{"resourceType": "CareTeam"}'
                        if r == NO_ID
                        else f'{{"id": "{r}", "resourceType": "CareTeam"}}'
                    )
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


async def _collect(
    page_size: Optional[int],
    include_only_properties: Optional[List[str]] = None,
) -> List[str]:
    rows: List[str] = []
    parameters = get_fhir_receiver_parameters()
    if include_only_properties:
        parameters.include_only_properties = include_only_properties
    async for result in FhirReceiverProcessor.get_batch_results_paging_async(
        last_updated_after=None,
        last_updated_before=None,
        limit=None,
        page_size=page_size,
        parameters=parameters,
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


U1, U2, U3 = (
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
)


def _row(rid: str, *identifiers: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {"resourceType": "CareTeam", "id": rid}
    if identifiers:
        row["identifier"] = list(identifiers)
    return row


def _uuid_ident(value: str, ident_id: Optional[str] = None) -> Dict[str, Any]:
    ident: Dict[str, Any] = {"system": UUID_IDENTIFIER_SYSTEM, "value": value}
    if ident_id:
        ident["id"] = ident_id
    return ident


FOREIGN = {"system": "http://example.test/npi", "value": "x"}
FOREIGN_SYSTEM_WITH_UUID_ID = {
    "id": "uuid",
    "system": "http://example.test/other",
    "value": "no",
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "include_only, calls, expected_ids, expected_cursors",
    [
        pytest.param(
            None,
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=[
                                _row("pr-1", _uuid_ident(U1)),
                                _row("pr-2", _uuid_ident(U2)),
                            ]
                        )
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[_row("pr-3", _uuid_ident(U3))])]),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, U2, U3],
            id="identifier-present-sends-uuid-cursor",
        ),
        pytest.param(
            None,
            [
                FakeCall(pages=[FakePage(rows=["pr-1", "pr-2"])]),
                FakeCall(pages=[FakePage(rows=["pr-3"])]),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, "pr-2", "pr-3"],
            id="identifier-absent-sends-logical-id-like-master",
        ),
        pytest.param(
            ["id"],
            [
                FakeCall(pages=[FakePage(rows=["pr-1", "pr-2"])]),
                FakeCall(pages=[FakePage(rows=["pr-3"])]),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, "pr-2", "pr-3"],
            id="identifier-stripped-by-include-only-properties-sends-logical-id",
        ),
        pytest.param(
            None,
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=[_row(U1, _uuid_ident(U1)), _row(U2, _uuid_ident(U2))]
                        )
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            [U1, U2],
            [None, U2],
            id="uuid-logical-id-sends-that-uuid",
        ),
        pytest.param(
            None,
            [
                FakeCall(
                    pages=[
                        FakePage(rows=[_row("pr-1", FOREIGN), _row("pr-2", FOREIGN)])
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2"],
            [None, "pr-2"],
            id="only-a-foreign-identifier-sends-logical-id",
        ),
        pytest.param(
            None,
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=[
                                _row("pr-1", FOREIGN_SYSTEM_WITH_UUID_ID),
                                _row(
                                    "pr-2",
                                    FOREIGN_SYSTEM_WITH_UUID_ID,
                                    _uuid_ident(U2, "other"),
                                ),
                            ]
                        )
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2"],
            [None, U2],
            id="identifier-matched-by-system-not-by-id",
        ),
    ],
)
async def test_paging_fallback_cursor_source(
    monkeypatch: pytest.MonkeyPatch,
    include_only: Optional[List[str]],
    calls: List[FakeCall],
    expected_ids: List[str],
    expected_cursors: List[Optional[str]],
) -> None:
    state = _run_walk(monkeypatch, calls, 2)
    rows = await _collect(2, include_only)

    assert _ids(rows) == expected_ids
    assert state["sent_cursors"] == expected_cursors


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "calls, expected_ids, expected_cursors",
    [
        pytest.param(
            # the uuid cursor U2 is sent, and the next page ends on U2 again: stop, drop that page
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=[
                                _row("pr-1", _uuid_ident(U1)),
                                _row("pr-2", _uuid_ident(U2)),
                            ]
                        )
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[_row("pr-x", _uuid_ident(U2))])]),
            ],
            ["pr-1", "pr-2"],
            [None, U2],
            id="repeated-sent-uuid-cursor-stops-even-though-logical-ids-differ",
        ),
        pytest.param(
            # same logical id on the last row of two pages, but the cursors sent differ: the walk goes on
            [
                FakeCall(
                    pages=[
                        FakePage(
                            rows=[
                                _row("pr-1", _uuid_ident(U1)),
                                _row("pr-2", _uuid_ident(U2)),
                            ]
                        )
                    ]
                ),
                FakeCall(pages=[FakePage(rows=[_row("pr-2", _uuid_ident(U3))])]),
                FakeCall(pages=[FakePage(rows=[])]),
            ],
            ["pr-1", "pr-2", "pr-2"],
            [None, U2, U3],
            id="same-logical-id-with-a-new-uuid-cursor-is-not-a-repeat",
        ),
        pytest.param(
            # a row without the identifier falls back to the logical id, and a repeat of that id still stops
            [
                FakeCall(pages=[FakePage(rows=["pr-1", "pr-2"])]),
                FakeCall(pages=[FakePage(rows=["pr-1", "pr-2"])]),
            ],
            ["pr-1", "pr-2"],
            [None, "pr-2"],
            id="repeated-logical-id-fallback-cursor-still-stops",
        ),
    ],
)
async def test_guard_checks_the_cursor_that_was_sent(
    monkeypatch: pytest.MonkeyPatch,
    calls: List[FakeCall],
    expected_ids: List[str],
    expected_cursors: List[Optional[str]],
) -> None:
    state = _run_walk(monkeypatch, calls, 2)
    rows = await _collect(2)

    assert _ids(rows) == expected_ids
    assert state["sent_cursors"] == expected_cursors
    assert len(state["sent_cursors"]) == len(calls)


@pytest.mark.asyncio
async def test_logical_id_cursor_is_logged_only_when_the_uuid_identifier_is_missing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    calls = [
        FakeCall(pages=[FakePage(rows=[_row("pr-1", _uuid_ident(U1))])]),
        FakeCall(pages=[FakePage(rows=["pr-2"])]),
        FakeCall(pages=[FakePage(rows=[])]),
    ]
    _run_walk(monkeypatch, calls, page_size=1)

    with caplog.at_level(logging.INFO):
        await _collect(page_size=1)

    messages = [
        r.getMessage() for r in caplog.records if "is the logical id" in r.getMessage()
    ]
    assert len(messages) == 1
    assert "page 2" in messages[0]


@pytest.mark.asyncio
async def test_no_logical_id_log_when_the_server_sends_next_links(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # the fallback is never reached, so no id:above is sent and nothing is logged
    calls = [
        FakeCall(
            pages=[
                FakePage(rows=["pr-1"], next_url="http://fhir-server/CareTeam?_count=1")
            ]
        ),
        FakeCall(pages=[FakePage(rows=[])]),
    ]
    _run_walk(monkeypatch, calls, page_size=1)

    with caplog.at_level(logging.INFO):
        await _collect(page_size=1)

    assert not [r for r in caplog.records if "is the logical id" in r.getMessage()]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "use_uuid_for_id_above, first_page_rows, expected_cursors",
    [
        pytest.param(
            True,
            [
                _row("pr-1", _uuid_ident(U1, "uuid")),
                _row("pr-2", _uuid_ident(U2, "uuid")),
            ],
            [None, U2],
            id="flag-on-uuid-identifier-is-the-cursor",
        ),
        pytest.param(
            True,
            [_row("pr-1", _uuid_ident(U1)), _row("pr-2", _uuid_ident(U2))],
            [None, U2],
            id="flag-on-matched-by-system-without-identifier-id",
        ),
        pytest.param(
            True,
            [_row("pr-1"), _row("pr-2")],
            [None],
            id="flag-on-no-identifier-ends-the-walk",
        ),
        pytest.param(
            False,
            [
                _row("pr-1", _uuid_ident(U1, "uuid")),
                _row("pr-2", _uuid_ident(U2, "uuid")),
            ],
            [None, "pr-2"],
            id="flag-off-uses-the-logical-id",
        ),
    ],
)
async def test_streaming_cursor_source(
    monkeypatch: pytest.MonkeyPatch,
    use_uuid_for_id_above: bool,
    first_page_rows: List[Any],
    expected_cursors: List[Optional[str]],
) -> None:
    calls = [
        FakeCall(pages=[FakePage(rows=first_page_rows)]),
        FakeCall(pages=[FakePage(rows=[])]),
    ]
    state = _run_walk(monkeypatch, calls, 2)
    parameters = get_fhir_receiver_parameters()
    parameters.use_uuid_for_id_above = use_uuid_for_id_above

    async for _ in FhirReceiverProcessor.get_batch_result_streaming_async(
        last_updated_after=None,
        last_updated_before=None,
        parameters=parameters,
        server_url="http://fhir-server",
    ):
        pass

    assert state["sent_cursors"] == expected_cursors
