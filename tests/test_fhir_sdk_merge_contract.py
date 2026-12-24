"""Contract test: the SDK merge clears a stale next link on the last page (DCON-7428).

The receiver paging stop rules rely on helix.fhir.client.sdk 5.0.29, which clears the merged
next link when the last page has none. Mocked paging tests cannot catch an SDK that keeps a
stale link (5.0.28 did), so this test runs the real FhirGetResponseFactory and append.

All ids and payloads here are synthetic.
"""

import json
from typing import Any, List, Optional

from compressedfhir.utilities.compressed_dict.v1.compressed_dict_storage_mode import (
    CompressedDictStorageMode,
)
from helix_fhir_client_sdk.responses.get.fhir_get_response_factory import (
    FhirGetResponseFactory,
)


def _real_sdk_page(next_url: Optional[str], resource_ids: List[str]) -> Any:
    """Build one page with the real SDK response factory (no mocks)."""
    body = json.dumps(
        {
            "resourceType": "Bundle",
            "entry": [
                {"resource": {"resourceType": "CareTeam", "id": resource_id}}
                for resource_id in resource_ids
            ],
        }
    )
    return FhirGetResponseFactory.create(
        request_id="synth-request",
        url="https://fhir.example.test/CareTeam",
        response_text=body,
        error=None,
        access_token=None,
        total_count=None,
        status=200,
        next_url=next_url,
        extra_context_to_return=None,
        resource_type="CareTeam",
        id_=None,
        response_headers=[],
        results_by_url=[],
        storage_mode=CompressedDictStorageMode(),
        create_operation_outcome_for_error=False,
    )


def test_sdk_merge_of_last_page_without_next_link_clears_next_link() -> None:
    # Arrange
    first_page = _real_sdk_page(
        next_url="https://fhir.example.test/CareTeam?id:above=ct-synth-0001",
        resource_ids=["ct-synth-0001"],
    )
    last_page = _real_sdk_page(next_url=None, resource_ids=["ct-synth-0002"])

    # Act
    merged = first_page.append(last_page)

    # Assert
    assert [r.get("id") for r in merged.get_resources()] == [
        "ct-synth-0001",
        "ct-synth-0002",
    ]
    assert merged.next_url is None
