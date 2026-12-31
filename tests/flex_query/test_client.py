"""
Unit-Tests für den asynchronen IBKR Flex Query Web Service Client.
"""

from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import ClientResponse

from app.core.config import FlexQueryConfig
from app.services.flex_query.client import (
    FlexQueryAuthError,
    FlexQueryRateLimitError,
    FlexQueryServiceError,
    FlexQueryTimeoutError,
    FlexWebServiceClient,
)


@pytest.fixture
def flex_config() -> FlexQueryConfig:
    return FlexQueryConfig(
        token="DUMMY_TOKEN",
        query_id="123456",
        base_url="https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService",
        max_retries=3,
        retry_delay_s=0.01,
        enabled=True,
    )


def _mock_response(status: int, text: str) -> AsyncMock:
    resp = AsyncMock(spec=ClientResponse)
    resp.status = status
    resp.text = AsyncMock(return_value=text)
    return resp


@pytest.mark.asyncio
async def test_request_reference_code_success(flex_config: FlexQueryConfig) -> None:
    """Prüft den erfolgreichen Abruf eines ReferenceCode via SendRequest."""
    client = FlexWebServiceClient(flex_config)
    success_xml = """<FlexStatementResponse timestamp="25 September, 2026 10:00 AM EDT">
        <Status>Success</Status>
        <ReferenceCode>1234567890</ReferenceCode>
        <Url>https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/GetStatement</Url>
    </FlexStatementResponse>"""

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(200, success_xml)
        mock_get.return_value = mock_ctx

        ref_code = await client.request_reference_code()
        assert ref_code == "1234567890"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error_code", "error_message"),
    [
        ("1012", "Token has expired."),
        ("1015", "Token is invalid."),
        ("1017", "Reference code is invalid."),
        ("1018", "Too many requests / invalid token."),
    ],
)
async def test_request_reference_code_auth_error(
    flex_config: FlexQueryConfig,
    error_code: str,
    error_message: str,
) -> None:
    """Verifies that IBKR Flex authentication and token expiry codes raise FlexQueryAuthError."""
    client = FlexWebServiceClient(flex_config)
    error_xml = f"""<FlexStatementResponse timestamp="25 September, 2026 10:00 AM EDT">
        <Status>Fail</Status>
        <ErrorCode>{error_code}</ErrorCode>
        <ErrorMessage>{error_message}</ErrorMessage>
    </FlexStatementResponse>"""

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(200, error_xml)
        mock_get.return_value = mock_ctx

        with pytest.raises(FlexQueryAuthError, match=error_code):
            await client.request_reference_code()


@pytest.mark.asyncio
async def test_request_reference_code_rate_limit(flex_config: FlexQueryConfig) -> None:
    """Prüft die Auslösung von FlexQueryRateLimitError bei IBKR Code 1016."""
    client = FlexWebServiceClient(flex_config)
    error_xml = """<FlexStatementResponse timestamp="25 September, 2026 10:00 AM EDT">
        <Status>Warn</Status>
        <ErrorCode>1016</ErrorCode>
        <ErrorMessage>Too many requests have been made.</ErrorMessage>
    </FlexStatementResponse>"""

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(200, error_xml)
        mock_get.return_value = mock_ctx

        with pytest.raises(FlexQueryRateLimitError, match="Too many requests"):
            await client.request_reference_code()


@pytest.mark.asyncio
async def test_request_reference_code_missing_credentials() -> None:
    """Prüft, dass fehlender Token oder fehlende Query-ID FlexQueryAuthError auslösen."""
    empty_config = FlexQueryConfig(token="", query_id="")
    client = FlexWebServiceClient(empty_config)

    with pytest.raises(FlexQueryAuthError, match="nicht konfiguriert"):
        await client.request_reference_code()


@pytest.mark.asyncio
async def test_fetch_statement_xml_immediate_success(
    flex_config: FlexQueryConfig,
) -> None:
    """Prüft den sofortigen Empfang eines fertigen FlexQueryResponse-XML."""
    client = FlexWebServiceClient(flex_config)
    xml_data = "<FlexQueryResponse queryName='Test'><FlexStatements count='1'/></FlexQueryResponse>"

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(200, xml_data)
        mock_get.return_value = mock_ctx

        statement = await client.fetch_statement_xml("1234567890")
        assert "<FlexQueryResponse" in statement


@pytest.mark.asyncio
async def test_fetch_statement_xml_polling_1019_then_success(
    flex_config: FlexQueryConfig,
) -> None:
    """Prüft das Backoff-Polling bei Status 1019 bis zur erfolgreichen Auslieferung."""
    client = FlexWebServiceClient(flex_config)
    pending_xml = """<FlexStatementResponse>
        <Status>Warn</Status>
        <ErrorCode>1019</ErrorCode>
        <ErrorMessage>Statement generation in progress. Please try again shortly.</ErrorMessage>
    </FlexStatementResponse>"""
    completed_xml = "<FlexQueryResponse><FlexStatements/></FlexQueryResponse>"

    with patch("aiohttp.ClientSession.get") as mock_get:
        resp_pending = _mock_response(200, pending_xml)
        resp_completed = _mock_response(200, completed_xml)

        mock_ctx_pending = AsyncMock()
        mock_ctx_pending.__aenter__.return_value = resp_pending

        mock_ctx_completed = AsyncMock()
        mock_ctx_completed.__aenter__.return_value = resp_completed

        mock_get.side_effect = [mock_ctx_pending, mock_ctx_completed]

        statement = await client.fetch_statement_xml("1234567890")
        assert "<FlexQueryResponse" in statement
        assert mock_get.call_count == 2


@pytest.mark.asyncio
async def test_fetch_statement_xml_timeout_after_max_retries(
    flex_config: FlexQueryConfig,
) -> None:
    """Prüft FlexQueryTimeoutError nach Überschreitung von max_retries bei Status 1019."""
    client = FlexWebServiceClient(flex_config)
    pending_xml = """<FlexStatementResponse>
        <Status>Warn</Status>
        <ErrorCode>1019</ErrorCode>
        <ErrorMessage>Statement generation in progress.</ErrorMessage>
    </FlexStatementResponse>"""

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(200, pending_xml)
        mock_get.return_value = mock_ctx

        with pytest.raises(FlexQueryTimeoutError, match="nicht fertiggestellt"):
            await client.fetch_statement_xml("1234567890")

        assert mock_get.call_count == flex_config.max_retries


@pytest.mark.asyncio
async def test_fetch_statement_xml_server_error(flex_config: FlexQueryConfig) -> None:
    """Prüft FlexQueryServiceError bei HTTP-500-Antwort auf GetStatement."""
    client = FlexWebServiceClient(flex_config)

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(500, "Internal Server Error")
        mock_get.return_value = mock_ctx

        with pytest.raises(FlexQueryServiceError, match="HTTP 500"):
            await client.fetch_statement_xml("1234567890")


@pytest.mark.asyncio
async def test_flex_client_edge_branches_http_size_xml_and_fetch_statement(
    flex_config: FlexQueryConfig,
) -> None:
    """Deckt HTTP!=200, 50-MB-Limit, fehlenden ReferenceCode, GetStatement-Fehler und fetch_statement ab."""
    client = FlexWebServiceClient(flex_config)

    # 1. SendRequest HTTP 503
    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(503, "Service Unavailable")
        mock_get.return_value = mock_ctx
        with pytest.raises(FlexQueryServiceError, match="HTTP 503"):
            await client.request_reference_code()

    # 2. SendRequest > 50 MB size limit
    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(
            200, "X" * (50 * 1024 * 1024 + 1)
        )
        mock_get.return_value = mock_ctx
        with pytest.raises(FlexQueryServiceError, match="50 MB"):
            await client.request_reference_code()

    # 3. Success without ReferenceCode & unknown non-auth error code
    with pytest.raises(FlexQueryServiceError, match="keinen ReferenceCode"):
        client._extract_reference_code(
            "<FlexStatementResponse><Status>Success</Status></FlexStatementResponse>"
        )
    with pytest.raises(FlexQueryServiceError, match="9999"):
        client._extract_reference_code(
            "<FlexStatementResponse><Status>Fail</Status><ErrorCode>9999</ErrorCode><ErrorMessage>Unknown</ErrorMessage></FlexStatementResponse>"
        )

    # 4. GetStatement > 50 MB & non-1019 error code
    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(
            200, "Y" * (50 * 1024 * 1024 + 1)
        )
        mock_get.return_value = mock_ctx
        with pytest.raises(FlexQueryServiceError, match="50 MB"):
            await client.fetch_statement_xml("REF1")

    with patch("aiohttp.ClientSession.get") as mock_get:
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__.return_value = _mock_response(
            200,
            "<FlexStatementResponse><Status>Fail</Status><ErrorCode>1020</ErrorCode><ErrorMessage>Invalid Ref</ErrorMessage></FlexStatementResponse>",
        )
        mock_get.return_value = mock_ctx
        with pytest.raises(FlexQueryServiceError, match="Code 1020"):
            await client.fetch_statement_xml("REF1")

    # 5. High-level fetch_statement orchestrator
    with (
        patch.object(
            client, "request_reference_code", AsyncMock(return_value="REF_99")
        ) as mock_req,
        patch.object(
            client,
            "fetch_statement_xml",
            AsyncMock(return_value="<FlexQueryResponse/>"),
        ) as mock_fetch,
    ):
        xml = await client.fetch_statement(token="T1", query_id="Q1")
        assert xml == "<FlexQueryResponse/>"
        mock_req.assert_awaited_once_with(token="T1", query_id="Q1")
        mock_fetch.assert_awaited_once_with(reference_code="REF_99", token="T1")
