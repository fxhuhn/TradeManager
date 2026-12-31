"""Security-Negativtests für externe Eingangsvektoren (XXE, Path Traversal, SQLi, Token-Redaction)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import aiosqlite
import pytest

from app.core.config import Config, FlexQueryConfig
from app.services.container_manager import DockerContainerManager
from app.services.csv_reader import load_csv
from app.services.flex_query.client import (
    FlexQueryServiceError,
    FlexWebServiceClient,
)
from app.services.flex_query.parser import parse_flex_xml
from app.services.importer import run_csv_import

XXE_FILE_PAYLOAD = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
    "<FlexQueryResponse><Status>&xxe;</Status></FlexQueryResponse>"
)

XXE_PARAMETER_ENTITY_PAYLOAD = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<!DOCTYPE foo [<!ENTITY % dtd SYSTEM "http://127.0.0.1:9/evil.dtd"> %dtd;]>'
    "<FlexQueryResponse><Status>Success</Status></FlexQueryResponse>"
)

BILLION_LAUGHS_PAYLOAD = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    "<!DOCTYPE lolz ["
    '<!ENTITY lol "lol">'
    '<!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">'
    '<!ENTITY lol3 "&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;">'
    '<!ENTITY lol4 "&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;&lol3;">'
    "]>"
    "<FlexQueryResponse><Status>&lol4;</Status></FlexQueryResponse>"
)


@pytest.mark.security
@pytest.mark.parametrize(
    "malicious_xml",
    [
        pytest.param(XXE_FILE_PAYLOAD, id="xxe_file_entity"),
        pytest.param(XXE_PARAMETER_ENTITY_PAYLOAD, id="xxe_parameter_entity"),
        pytest.param(BILLION_LAUGHS_PAYLOAD, id="billion_laughs_bomb"),
    ],
)
def test_flex_parser_blocks_xxe_and_entity_expansion(malicious_xml: str) -> None:
    """Verifiziert, dass parse_flex_xml XXE- und Billion-Laughs-Payloads hart ablehnt."""
    # Act & Assert
    with pytest.raises(ValueError, match="Failed to parse Flex Query XML"):
        parse_flex_xml(malicious_xml)


@pytest.mark.security
@pytest.mark.parametrize(
    "malicious_xml",
    [
        pytest.param(XXE_FILE_PAYLOAD, id="xxe_file_entity"),
        pytest.param(XXE_PARAMETER_ENTITY_PAYLOAD, id="xxe_parameter_entity"),
        pytest.param(BILLION_LAUGHS_PAYLOAD, id="billion_laughs_bomb"),
    ],
)
def test_flex_client_blocks_xxe_in_reference_and_status_responses(
    malicious_xml: str,
) -> None:
    """Verifiziert, dass FlexWebServiceClient XXE-Payloads in SendRequest/GetStatement blockiert."""
    # Arrange
    client = FlexWebServiceClient(
        config=FlexQueryConfig(enabled=True, token="tok", query_id="123")
    )

    # Act & Assert: SendRequest XML parser
    with pytest.raises(FlexQueryServiceError, match="kein valides XML"):
        client._extract_reference_code(malicious_xml)

    # Act & Assert: GetStatement Status XML parser (ohne <FlexQueryResponse-Fastpath)
    status_bomb = malicious_xml.replace("FlexQueryResponse", "FlexStatementResponse")
    is_pending, error_message = client._check_pending_or_error(status_bomb)
    assert is_pending is False
    assert error_message == "Unbekanntes Antwortformat von IBKR"


@pytest.mark.security
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "malicious_name",
    [
        "../images/json",
        "ibkr/../../etc",
        "ibkr?force=1",
        "ibkr#fragment",
        "",
        "   ",
        "-leading-dash",
        "a" * 130,
        "ibkr;rm -rf /",
        "ibkr\nX-Injected: 1",
    ],
)
async def test_docker_container_manager_rejects_traversal_and_injection(
    tmp_path: Path,
    malicious_name: str,
) -> None:
    """Verifiziert, dass ungültige Container-Namen vor jedem Docker-Socket-Zugriff blockiert werden."""
    # Arrange
    fake_socket = tmp_path / "docker.sock"
    fake_socket.touch()
    manager = DockerContainerManager(docker_socket_path=str(fake_socket))

    # Act & Assert: ClientSession darf niemals geöffnet werden
    with patch(
        "aiohttp.ClientSession",
        side_effect=AssertionError(
            "Socket darf bei ungültigem Namen nicht geöffnet werden"
        ),
    ):
        restart_ok, restart_msg = await manager.restart_container(malicious_name)
        status_report = await manager.get_container_status(malicious_name)

    assert restart_ok is False
    assert "Ungültiger Container-Name" in restart_msg
    assert status_report.exists is False
    assert status_report.status == "invalid_name"
    assert status_report.error_message is not None
    assert "Ungültiger Container-Name" in status_report.error_message


@pytest.mark.security
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "injection_payload",
    [
        "'; DROP TABLE orders; --",
        '" OR 1=1 --',
        "TG_1; DELETE FROM orders;",
    ],
)
async def test_csv_import_neutralizes_sql_injection_payloads(
    tmp_path: Path,
    test_config: Config,
    db: aiosqlite.Connection,
    injection_payload: str,
) -> None:
    """Verifiziert, dass SQL-Injection-Strings in CSV-Feldern über parametrisiertes SQL neutralisiert werden."""
    # Arrange
    csv_file = tmp_path / "orders_2026_10_01.csv"
    escaped_payload = injection_payload.replace('"', '""')
    csv_file.write_text(
        "trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name,currency\n"
        f'"{escaped_payload}",ENTRY,AAPL,STK,SMART,DU123456,BUY,10,LMT,150.00,DAY,Momentum,USD\n',
        encoding="utf-8",
    )

    mock_ib = MagicMock()
    mock_ib.managedAccounts.return_value = ["DU123456"]
    mock_ib.isConnected.return_value = True
    mock_ib.positions.return_value = []
    mock_ib.accountValues.return_value = [
        MagicMock(account="DU123456", tag="NetLiquidation", value="100000"),
        MagicMock(account="DU123456", tag="AvailableFunds", value="50000"),
        MagicMock(account="DU123456", tag="TotalCashValue", value="50000"),
    ]
    mock_notifier = MagicMock()
    mock_notifier.send_importer_info = AsyncMock(return_value=True)
    queue: asyncio.Queue[str] = asyncio.Queue()

    # Act
    await run_csv_import(
        db=db,
        interactive_brokers=mock_ib,
        csv_path=csv_file,
        queue=queue,
        notifier=mock_notifier,
        config=test_config,
    )

    # Assert: Tabelle orders existiert intakt und enthält den Payload nur als harmlosen Textwert
    async with db.execute("SELECT trade_group_id, symbol FROM orders") as cursor:
        rows = await cursor.fetchall()
    assert len(rows) == 1
    assert rows[0]["trade_group_id"] == injection_payload
    assert rows[0]["symbol"] == "AAPL"


@pytest.mark.security
def test_load_csv_rejects_invalid_utf8_and_null_bytes(tmp_path: Path) -> None:
    """Verifiziert, dass kaputtes UTF-8 und Null-Bytes in CSV-Dateien sauber abgewiesen werden."""
    # Arrange
    bad_utf8_file = tmp_path / "orders_bad_utf8.csv"
    bad_utf8_file.write_bytes(b"\xff\xfe\x80\x81invalid_utf8")

    null_byte_file = tmp_path / "orders_null_byte.csv"
    null_byte_file.write_bytes(
        b"trade_group_id,bracket_role,symbol,sec_type,exchange,account_id,action,quantity,order_type,target_price,tif,strategy_name\n"
        b"TG\x001,ENTRY,AAPL,STK,SMART,DU1,BUY,10,LMT,150.0,DAY,Test\n"
    )

    # Act & Assert: kaputtes UTF-8 schlägt fail-closed fehl (leeres Dict);
    # Null-Byte-CSV führt weder zu Crash noch zu Speicher-/Parser-Korruption
    assert load_csv(bad_utf8_file) == {}
    parsed_null = load_csv(null_byte_file)
    assert isinstance(parsed_null, dict)


@pytest.mark.security
@pytest.mark.asyncio
async def test_flex_client_redacts_secret_token_on_network_errors() -> None:
    """Verifiziert, dass der API-Token bei aiohttp.ClientError niemals im Klartext geleakt wird."""
    # Arrange
    secret_token = "SUPER_SECRET_FLEX_TOKEN_999888"
    config = FlexQueryConfig(
        enabled=True,
        token=secret_token,
        query_id="12345",
        max_retries=1,
        retry_delay_s=0.0,
    )
    mock_session = MagicMock(spec=aiohttp.ClientSession)
    mock_session.closed = False
    mock_session.get.side_effect = aiohttp.ClientError(
        f"GET https://gdcdyn.interactivebrokers.com/SendRequest?t={secret_token}&q=12345 failed"
    )
    client = FlexWebServiceClient(config=config, session=mock_session)

    # Act & Assert: SendRequest
    with pytest.raises(FlexQueryServiceError) as send_exc:
        await client.request_reference_code()
    assert secret_token not in str(send_exc.value)
    assert "***REDACTED***" in str(send_exc.value)

    # Act & Assert: GetStatement
    with pytest.raises(FlexQueryServiceError) as fetch_exc:
        await client.fetch_statement_xml(reference_code="REF_123")
    assert secret_token not in str(fetch_exc.value)
    assert "***REDACTED***" in str(fetch_exc.value)
