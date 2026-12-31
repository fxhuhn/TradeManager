# filename: tests/services/test_notifier.py
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.services.notifier import (
    AsyncTelegramRateLimiter,
    TelegramNotifier,
    _format_slippage_line,
    _strip_html,
    build_tree_message,
)


@pytest.fixture
def mock_config() -> MagicMock:
    """Fixture providing a mock configuration with active Telegram settings."""
    config = MagicMock()
    config.telegram.bot_token = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
    config.telegram.chat_id = "987654321"
    config.telegram.rate_limit_delay_s = 0.1
    config.telegram.request_timeout_s = 5.0
    return config


def test_strip_html_removes_tags() -> None:
    """Verifies that _strip_html correctly strips HTML tags for logging."""
    # Arrange
    html_text = "<b>Hello</b> <a href='test'>World</a>"

    # Act
    cleaned = _strip_html(html_text)

    # Assert
    assert cleaned == "Hello World"


def test_strip_html_handles_empty_string() -> None:
    """Verifies that _strip_html returns an empty string when input is empty."""
    # Arrange
    text = ""

    # Act
    cleaned = _strip_html(text)

    # Assert
    assert cleaned == ""


@pytest.mark.asyncio
async def test_rate_limiter_enforces_delay() -> None:
    """Verifies that AsyncTelegramRateLimiter calls asyncio.sleep with correct duration."""
    # Arrange
    limiter = AsyncTelegramRateLimiter(delay_seconds=1.5)

    # Mock time.monotonic to return sequential values: 100.0, 100.5, 101.0, 102.0
    # First call: now = 100.0, elapsed = 100.0 >= 1.5 -> No sleep, last_sent = 100.5
    # Second call: now = 101.0, elapsed = 101.0 - 100.5 = 0.5 < 1.5 -> sleep_time = 1.0, last_sent = 102.0
    with (
        patch("time.monotonic", side_effect=[100.0, 100.5, 101.0, 102.0]),
        patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        # Act
        await limiter.wait()  # First call
        await limiter.wait()  # Second call

        # Assert
        mock_sleep.assert_called_once_with(1.0)


@pytest.mark.asyncio
async def test_notifier_with_dummy_token_is_inactive(
    mock_config: MagicMock,
) -> None:
    """Verifies that TelegramNotifier detects DUMMY bot token and operates in inactive mock mode."""
    # Arrange
    mock_config.telegram.bot_token = "DUMMY_TOKEN"
    notifier = TelegramNotifier(mock_config)

    # Act
    result = await notifier.send_message("Hello Test")

    # Assert
    assert not notifier.is_active
    assert result is True


@pytest.mark.asyncio
async def test_send_message_success(mock_config: MagicMock) -> None:
    """Verifies that send_message returns True when Telegram API returns 200."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    mock_response = AsyncMock()
    mock_response.status = 200

    # The context manager returned by post(...)
    mock_post_context = MagicMock()
    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_context.__aexit__ = AsyncMock(return_value=False)

    mock_session = AsyncMock()
    mock_session.post = MagicMock(return_value=mock_post_context)

    # The context manager returned by ClientSession()
    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock) as mock_wait,
    ):
        # Act
        result = await notifier.send_message("Success Msg")

        # Assert
        assert result is True
        mock_wait.assert_called_once()
        mock_session.post.assert_called_once()


@pytest.mark.asyncio
async def test_send_message_api_error(mock_config: MagicMock) -> None:
    """Verifies that send_message returns False when Telegram API returns non-200 status."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    mock_response = AsyncMock()
    mock_response.status = 400
    mock_response.text.return_value = "Bad Request"

    mock_post_context = MagicMock()
    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_context.__aexit__ = AsyncMock(return_value=False)

    mock_session = AsyncMock()
    mock_session.post = MagicMock(return_value=mock_post_context)

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock),
    ):
        # Act
        result = await notifier.send_message("Error Msg")

        # Assert
        assert result is False


@pytest.mark.asyncio
async def test_send_message_handles_http_exception(
    mock_config: MagicMock,
) -> None:
    """Verifies that send_message returns False and handles HTTP exceptions gracefully."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    mock_session = AsyncMock()
    mock_session.post = MagicMock(side_effect=Exception("Connection Refused"))

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock),
    ):
        # Act
        result = await notifier.send_message("Fail Msg")

        # Assert
        assert result is False


@pytest.mark.asyncio
async def test_send_system_status(mock_config: MagicMock) -> None:
    """Verifies that send_system_status formats the status message correctly."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act - Default system
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_system_status(title="SYSTEM START", emoji="🚀")

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "🚀 <b>TradeManager: SYSTEM START</b>" in called_text
        assert "└─ <b>Zeit:</b>" in called_text

    # Act - Custom system and details
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_system_status(
            title="VERBINDUNGSABBRUCH",
            emoji="🚨",
            system="IBKR Gateway",
            details="Socket disconnected",
        )

        mock_send.assert_called_once()
        called_text2 = mock_send.call_args[0][0]
        assert "🚨 <b>IBKR Gateway: VERBINDUNGSABBRUCH</b>" in called_text2
        assert "├─ <b>Details:</b> <i>Socket disconnected</i>" in called_text2
        assert "└─ <b>Zeit:</b>" in called_text2


def test_build_tree_message_single_row() -> None:
    """Verifies build_tree_message with a single row uses the terminal branch marker."""
    msg = build_tree_message(
        title="TEST TITLE",
        rows=[("Status", "OK")],
    )
    expected = "<b>TEST TITLE</b>\n└─ <b>Status:</b> OK"
    assert msg == expected


def test_build_tree_message_multiple_rows() -> None:
    """Verifies build_tree_message with multiple rows uses intermediate and terminal markers."""
    msg = build_tree_message(
        title="ORDER GEFÜLLT",
        context="AAPL",
        emoji="🟢",
        rows=[
            ("Typ", "EXIT (SELL)"),
            ("Menge", "9 @ 332.27"),
            ("System", "ID: 1452"),
        ],
    )
    expected_lines = [
        "🟢 <b>ORDER GEFÜLLT</b> | <code>AAPL</code>",
        "├─ <b>Typ:</b> EXIT (SELL)",
        "├─ <b>Menge:</b> 9 @ 332.27",
        "└─ <b>System:</b> ID: 1452",
    ]
    assert msg == "\n".join(expected_lines)


def test_build_tree_message_with_system_header() -> None:
    """Verifies build_tree_message formats system name in header."""
    msg = build_tree_message(
        title="SYSTEM START",
        emoji="🚀",
        system="TradeManager",
        rows=[("Zeit", "12.09.2026 12:00:00")],
    )
    assert (
        msg
        == "🚀 <b>TradeManager: SYSTEM START</b>\n└─ <b>Zeit:</b> 12.09.2026 12:00:00"
    )


def test_build_tree_message_filters_empty_rows() -> None:
    """Verifies build_tree_message omits None and empty-value rows properly."""
    msg = build_tree_message(
        title="FILTER TEST",
        rows=[
            ("Aktiv", "Ja"),
            ("Leer", ""),
            ("None-Wert", None),
            None,
            ("Abschluss", "Fertig"),
        ],
    )
    expected = "<b>FILTER TEST</b>\n├─ <b>Aktiv:</b> Ja\n└─ <b>Abschluss:</b> Fertig"
    assert msg == expected


def test_build_tree_message_strips_legacy_prefixes() -> None:
    """Verifies build_tree_message strips legacy bullet and tree markers in raw string rows."""
    msg = build_tree_message(
        title="STRIP TEST",
        rows=[
            "• Bullet Item",
            "├─ <b>Existing:</b> Tree Item",
            "└─ Final Item",
        ],
    )
    assert "├─ Bullet Item" in msg
    assert "├─ <b>Existing:</b> Tree Item" in msg
    assert "└─ Final Item" in msg


@pytest.mark.asyncio
async def test_send_order_filled_formatting(mock_config: MagicMock) -> None:
    """Verifies that send_order_filled constructs a correct HTML message."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_order_filled(
            symbol="AAPL",
            bracket_role="ENTRY",
            action="BUY",
            quantity=Decimal("100"),
            execution_price=Decimal("150.50"),
            order_type="LMT",
            order_id=123,
            strategy_name="Momentum",
            limit_price=Decimal("152.00"),
        )

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "🟢 <b>ORDER GEFÜLLT</b> | <code>AAPL</code>" in called_text
        assert "<b>Typ:</b> <code>ENTRY</code> (BUY)" in called_text
        # With limit_price set, Limit → Fill format is used instead of Menge
        assert "<b>Limit:</b> <code>152.00</code>" in called_text
        assert "<b>Fill:</b> <code>150.50</code>" in called_text
        assert "<b>Wert:</b> <code>$ 15,050.00</code>" in called_text
        # Slippage line must appear (positive price difference formatted as absolute value with Vorteil label)
        assert "Slippage:" in called_text
        assert "1.50" in called_text
        assert "Vorteil" in called_text
        assert "ID: <code>123</code>" in called_text
        assert "<i>Momentum</i>" in called_text


@pytest.mark.asyncio
async def test_send_order_filled_market_price(mock_config: MagicMock) -> None:
    """Verifies that send_order_filled handles None execution price as market execution."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_order_filled(
            symbol="AAPL",
            bracket_role="ENTRY",
            action="BUY",
            quantity=Decimal("100"),
            execution_price=None,
            order_type="MKT",
            order_id=123,
            strategy_name="Momentum",
        )

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "@ <code>MKT</code>" in called_text
        assert "<b>Wert:</b> <code>$ 0.00</code>" in called_text


@pytest.mark.asyncio
async def test_send_order_failed_formatting(mock_config: MagicMock) -> None:
    """Verifies that send_order_failed constructs correct error messages."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Fatal error
        await notifier.send_order_failed(
            order_id=123,
            tws_code=201,
            reason="Order rejected",
            symbol="AAPL",
            bracket_role="ENTRY",
            is_fatal=True,
        )

        # Warning/Cancel
        await notifier.send_order_failed(
            order_id=456,
            tws_code=202,
            reason="User cancelled",
            symbol="MSFT",
            bracket_role="SL",
            is_fatal=False,
        )

        # Assert
        assert mock_send.call_count == 2
        fatal_msg = mock_send.call_args_list[0][0][0]
        cancel_msg = mock_send.call_args_list[1][0][0]

        assert "🚨 <b>ORDER FEHLGESCHLAGEN</b> | <code>ID: 123</code>" in fatal_msg
        assert "Symbol/Typ:</b> <code>AAPL</code> (ENTRY)" in fatal_msg
        assert "TWS-Code:</b> <code>201</code>" in fatal_msg
        assert "Grund:</b> <i>Order rejected</i>" in fatal_msg

        assert "🚫 <b>ORDER CANCELED</b> | <code>ID: 456</code>" in cancel_msg


@pytest.mark.asyncio
async def test_send_importer_info_formatting(mock_config: MagicMock) -> None:
    """Verifies that send_importer_info constructs correct import statistics message."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_importer_info(
            file_name="orders_2026_07_03.csv",
            status="SUCCESS",
            details="Imported 5 trade groups.",
        )

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert (
            "📁 <b>DATEN IMPORT</b> | <code>orders_2026_07_03.csv</code>" in called_text
        )
        assert "<b>Status:</b> <code>SUCCESS</code>" in called_text
        assert "<b>Details:</b> <i>Imported 5 trade groups.</i>" in called_text


@pytest.mark.asyncio
async def test_send_bracket_order_submitted_empty(
    mock_config: MagicMock,
) -> None:
    """Verifies that send_bracket_order_submitted returns False immediately when order list is empty."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    result = await notifier.send_bracket_order_submitted(
        symbol="AAPL", trade_group_id="G1", strategy_name="Momentum", orders=[]
    )

    # Assert
    assert result is False


@pytest.mark.asyncio
async def test_send_bracket_order_submitted_formatting(
    mock_config: MagicMock,
) -> None:
    """Verifies that send_bracket_order_submitted formats single and multiple orders correctly."""
    # Arrange
    notifier = TelegramNotifier(mock_config)
    single_order = [
        {
            "role": "ENTRY",
            "action": "BUY",
            "quantity": 100,
            "order_type": "LMT",
            "price": 150.0,
        }
    ]
    multiple_orders = [
        {
            "role": "ENTRY",
            "action": "BUY",
            "quantity": 100,
            "order_type": "LMT",
            "price": 150.0,
        },
        {
            "role": "SL",
            "action": "SELL",
            "quantity": 100,
            "order_type": "STP",
            "price": 140.0,
        },
    ]

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Test single order title
        await notifier.send_bracket_order_submitted(
            symbol="AAPL",
            trade_group_id="",
            strategy_name="Momentum",
            orders=single_order,
        )

        # Test multiple orders title and group id
        await notifier.send_bracket_order_submitted(
            symbol="MSFT",
            trade_group_id="G123",
            strategy_name="Momentum",
            orders=multiple_orders,
        )

        # Assert
        assert mock_send.call_count == 2
        single_msg = mock_send.call_args_list[0][0][0]
        multi_msg = mock_send.call_args_list[1][0][0]

        assert "📤 <b>ORDER GESENDET</b> | <code>AAPL</code>" in single_msg
        assert "ENTRY:</b> <code>BUY 100</code> @ <code>150.00</code>" in single_msg
        assert "System:</b> <i>Momentum</i>" in single_msg

        assert "📤 <b>BRACKET ORDER GESENDET</b> | <code>MSFT</code>" in multi_msg
        assert "ENTRY:</b> <code>BUY 100</code> @ <code>150.00</code>" in multi_msg
        assert "SL:</b> <code>SELL 100</code> @ <code>140.00</code>" in multi_msg
        # Group ID must NOT appear anymore — only strategy name
        assert "Group:" not in multi_msg
        assert "<i>Momentum</i>" in multi_msg


@pytest.mark.asyncio
async def test_send_margin_limit_exceeded(mock_config: MagicMock) -> None:
    """Verifies that send_margin_limit_exceeded formats the limits correctly."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_margin_limit_exceeded(
            symbol="AAPL",
            account_id="DU123",
            init_margin_after=Decimal("150000"),
            limit_value=Decimal("120000"),
            cushion_percentage=Decimal("8.5"),
        )

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "🚨 <b>MARGIN-LIMIT ÜBERSCHRITTEN</b>" in called_text
        assert "DU123" in called_text
        assert "$ 150,000.00" in called_text
        assert "$ 120,000.00" in called_text
        assert "8.5%" in called_text


@pytest.mark.asyncio
async def test_send_high_margin_usage_warning(mock_config: MagicMock) -> None:
    """Verifies that send_high_margin_usage_warning formats correctly."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_high_margin_usage_warning(
            symbol="AAPL",
            account_id="DU123",
            usage_percentage=Decimal("55.4"),
            init_margin_after=Decimal("110000"),
            net_liquidation=Decimal("200000"),
        )

        # Assert
        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "⚠️ <b>HOHE MARGIN-AUSLASTUNG (>50%)</b>" in called_text
        assert "55.4%" in called_text
        assert "$ 110,000.00" in called_text
        assert "$ 200,000.00" in called_text


def test_format_slippage_line_variants() -> None:
    """Verifies format of _format_slippage_line for BUY and SELL advantageous and disadvantageous scenarios."""
    from app.services.notifier import _format_slippage_line

    # 1. BUY favorable (Limit 309.58, Fill 306.71 -> 2.87 Vorteil)
    line_buy_vorteil = _format_slippage_line(
        Decimal("309.58"), Decimal("306.71"), "BUY"
    )
    assert "📈" in line_buy_vorteil
    assert "2.87" in line_buy_vorteil
    assert "0.93% Vorteil" in line_buy_vorteil

    # 2. BUY unfavorable (Limit 300.00, Fill 301.42 -> 1.42 Nachteil)
    line_buy_nachteil = _format_slippage_line(
        Decimal("300.00"), Decimal("301.42"), "BUY"
    )
    assert "📉" in line_buy_nachteil
    assert "1.42" in line_buy_nachteil
    assert "0.47% Nachteil" in line_buy_nachteil

    # 3. SELL favorable (Limit 100.00, Fill 101.50 -> 1.50 Vorteil)
    line_sell_vorteil = _format_slippage_line(
        Decimal("100.00"), Decimal("101.50"), "SELL"
    )
    assert "📈" in line_sell_vorteil
    assert "1.50" in line_sell_vorteil
    assert "1.50% Vorteil" in line_sell_vorteil

    # 5. FUT sec_type returns empty string to prevent cross-asset alerts
    line_fut = _format_slippage_line(
        Decimal("706.90"), Decimal("29418.00"), "BUY", sec_type="FUT"
    )
    assert line_fut == ""

    # 6. Cross-asset scale mismatch (> 300% divergence) returns empty string
    line_scale_mismatch = _format_slippage_line(
        Decimal("100.00"), Decimal("500.00"), "BUY", sec_type="STK"
    )
    assert line_scale_mismatch == ""


@pytest.mark.asyncio
async def test_send_order_filled_stop_order_label(mock_config: MagicMock) -> None:
    """Verifies that send_order_filled formats Stop label instead of Limit for SL orders."""
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_order_filled(
            symbol="AAPL",
            bracket_role="SL",
            action="SELL",
            quantity=Decimal("100"),
            execution_price=Decimal("148.50"),
            order_type="STP",
            order_id=456,
            strategy_name="Momentum",
            limit_price=Decimal("150.00"),
        )

        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "<b>Stop:</b> <code>150.00</code>" in called_text
        assert "<b>Limit:</b>" not in called_text


@pytest.mark.asyncio
async def test_send_order_filled_futures_suppresses_slippage(
    mock_config: MagicMock,
) -> None:
    """Verifies that send_order_filled does not render slippage line for FUT sec_type."""
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        await notifier.send_order_filled(
            symbol="MNQU6",
            bracket_role="ENTRY",
            action="BUY",
            quantity=Decimal("1"),
            execution_price=Decimal("29418.00"),
            order_type="MKT",
            order_id=789,
            strategy_name="BounceBandit",
            limit_price=Decimal("706.90"),
            sec_type="FUT",
        )

        mock_send.assert_called_once()
        called_text = mock_send.call_args[0][0]
        assert "Slippage:" not in called_text


@pytest.mark.asyncio
async def test_send_broker_connection_status_disconnected_and_connected(
    mock_config: MagicMock,
) -> None:
    """Verifies that send_broker_connection_status formats and sends alerts for disconnect and reconnect."""
    notifier = TelegramNotifier(mock_config)
    notifier.send_message = AsyncMock(return_value=True)

    # 1. Disconnected
    result_disconnected = await notifier.send_broker_connection_status(
        is_connected=False,
        error_code=1100,
        details="Connectivity between CapTrader and TWS has been lost.",
    )
    assert result_disconnected is True
    notifier.send_message.assert_called_once()
    msg_disconnect = notifier.send_message.call_args[0][0]
    assert "🚨" in msg_disconnect
    assert "IBKR Gateway: VERBINDUNGSABBRUCH" in msg_disconnect
    assert "Zeit:" in msg_disconnect

    # 2. Connected
    notifier.send_message.reset_mock()
    result_connected = await notifier.send_broker_connection_status(
        is_connected=True,
        error_code=1102,
        details="Connectivity between CapTrader and TWS has been restored.",
    )
    assert result_connected is True
    notifier.send_message.assert_called_once()
    msg_connect = notifier.send_message.call_args[0][0]
    assert "✅" in msg_connect
    assert "IBKR Gateway: WIEDERVERBUNDEN" in msg_connect
    assert "Zeit:" in msg_connect


def test_clean_html_text_removes_br_tags() -> None:
    """Verifies that _clean_html_text removes <br>, <br/>, <br > tags and handles empty input."""
    from app.services.notifier import _clean_html_text

    assert _clean_html_text("") == ""
    assert (
        _clean_html_text("PLEASE LOGIN <br>AND VERIFY<br/>USING TOKEN<BR />NOW")
        == "PLEASE LOGIN AND VERIFY USING TOKEN NOW"
    )


@pytest.mark.asyncio
async def test_send_message_html_parse_error_fallback(mock_config: MagicMock) -> None:
    """Verifies that send_message retries with plain text when Telegram returns 400 HTML parse error."""
    notifier = TelegramNotifier(mock_config)

    mock_error_response = AsyncMock()
    mock_error_response.status = 400
    mock_error_response.text.return_value = '{"ok":false,"error_code":400,"description":"Bad Request: can\'t parse entities"}'

    mock_success_response = AsyncMock()
    mock_success_response.status = 200

    mock_post_context_1 = MagicMock()
    mock_post_context_1.__aenter__ = AsyncMock(return_value=mock_error_response)
    mock_post_context_1.__aexit__ = AsyncMock(return_value=False)

    mock_post_context_2 = MagicMock()
    mock_post_context_2.__aenter__ = AsyncMock(return_value=mock_success_response)
    mock_post_context_2.__aexit__ = AsyncMock(return_value=False)

    mock_session = AsyncMock()
    mock_session.post = MagicMock(
        side_effect=[mock_post_context_1, mock_post_context_2]
    )

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock),
    ):
        result = await notifier.send_message(
            "<b>Header</b>\n<i>Some <unsupported>text</i>"
        )

        assert result is True
        assert mock_session.post.call_count == 2
        second_call_payload = mock_session.post.call_args_list[1][1]["json"]
        assert "parse_mode" not in second_call_payload
        assert second_call_payload["text"] == "Header\nSome text"


@pytest.mark.asyncio
async def test_send_message_includes_reply_markup(mock_config: MagicMock) -> None:
    """Verifiziert, dass reply_markup im JSON-Payload an Telegram übergeben wird."""
    notifier = TelegramNotifier(mock_config)
    mock_response = AsyncMock()
    mock_response.status = 200

    mock_post_context = MagicMock()
    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_context.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.post = MagicMock(return_value=mock_post_context)

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    inline_keyboard = {
        "inline_keyboard": [[{"text": "Button", "callback_data": "btn"}]]
    }

    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock),
    ):
        result = await notifier.send_message("Test Text", reply_markup=inline_keyboard)

        assert result is True
        payload = mock_session.post.call_args[1]["json"]
        assert payload["reply_markup"] == inline_keyboard


@pytest.mark.asyncio
async def test_send_interactive_reconnect_alert(mock_config: MagicMock) -> None:
    """Verifiziert send_interactive_reconnect_alert mit Button-Markup."""
    notifier = TelegramNotifier(mock_config)
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        result = await notifier.send_interactive_reconnect_alert(
            title="Verbindung verloren",
            container_name="ibkr",
            button_text="Neu starten",
            callback_data="restart_ibkr",
        )

        assert result is True
        mock_send.assert_awaited_once()
        text_arg = mock_send.call_args[0][0]
        markup_arg = mock_send.call_args[1]["reply_markup"]

        assert "Verbindung verloren" in text_arg
        assert markup_arg["inline_keyboard"][0][0]["text"] == "Neu starten"
        assert markup_arg["inline_keyboard"][0][0]["callback_data"] == "restart_ibkr"


@pytest.mark.asyncio
async def test_answer_callback_query_success(mock_config: MagicMock) -> None:
    """Verifiziert answer_callback_query bei Erfolg."""
    notifier = TelegramNotifier(mock_config)
    mock_response = AsyncMock()
    mock_response.status = 200

    mock_post_context = MagicMock()
    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_context.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.post = MagicMock(return_value=mock_post_context)

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    with patch("aiohttp.ClientSession", return_value=mock_client_session_context):
        result = await notifier.answer_callback_query("query_123", "OK Text")

        assert result is True
        payload = mock_session.post.call_args[1]["json"]
        assert payload["callback_query_id"] == "query_123"
        assert payload["text"] == "OK Text"


@pytest.mark.asyncio
async def test_answer_callback_query_inactive() -> None:
    """Verifiziert answer_callback_query wenn Notifier inaktiv ist."""
    config = MagicMock()
    config.telegram.bot_token = ""
    config.telegram.chat_id = ""

    notifier = TelegramNotifier(config)
    result = await notifier.answer_callback_query("query_123", "OK Text")
    assert result is True


@pytest.mark.asyncio
async def test_send_read_only_alert(mock_config: MagicMock) -> None:
    """Verifiziert send_read_only_alert mit formatiertem Text und Inline-Keyboard."""
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        result = await notifier.send_read_only_alert(
            details="The API interface is currently in Read-Only mode."
        )

        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        reply_markup = mock_send.call_args[1]["reply_markup"]

        assert "READ-ONLY MODUS" in message_arg
        assert "The API interface is currently in Read-Only mode." in message_arg
        assert "inline_keyboard" in reply_markup
        assert reply_markup["inline_keyboard"][0][0]["callback_data"] == "restart_ibkr"


def test_build_tree_message_empty_valid_rows_returns_header_line_only() -> None:
    """Verifies that build_tree_message returns only header_line when all rows are filtered out."""
    # Arrange
    rows = [None, ("", ""), ("  ", "  "), "   ", 12345]  # type: ignore[list-item]

    # Act
    result = build_tree_message("SYSTEM INFO", rows, emoji="ℹ️", context="main.py")

    # Assert
    assert result == "ℹ️ <b>SYSTEM INFO</b> | <code>main.py</code>"


def test_build_tree_message_strips_existing_tree_and_bullet_prefixes() -> None:
    """Verifies that build_tree_message cleans up existing prefixes like ├─, └─, •, and -."""
    # Arrange
    rows = [
        "├─ Line One",
        "└─ Line Two",
        "• Bullet Three",
        "- Dash Four",
    ]

    # Act
    result = build_tree_message("PREFIX TEST", rows)

    # Assert
    assert result == (
        "<b>PREFIX TEST</b>\n├─ Line One\n├─ Line Two\n├─ Bullet Three\n└─ Dash Four"
    )


def test_format_slippage_line_returns_empty_when_price_difference_is_zero() -> None:
    """Verifies that _format_slippage_line returns an empty string when limit_price equals execution_price."""
    # Arrange
    limit = Decimal("150.00")
    execution = Decimal("150.00")

    # Act
    slippage_text = _format_slippage_line(
        limit, execution, action="BUY", sec_type="STK"
    )

    # Assert
    assert slippage_text == ""


@pytest.mark.asyncio
async def test_send_message_plain_text_fallback_fails(mock_config: MagicMock) -> None:
    """Verifies that send_message returns False when plain-text retry also fails with non-200."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # First response: 400 with "can't parse entities"
    mock_first_response = AsyncMock()
    mock_first_response.status = 400
    mock_first_response.text = AsyncMock(
        return_value="Bad Request: can't parse entities in message"
    )

    mock_first_post = MagicMock()
    mock_first_post.__aenter__ = AsyncMock(return_value=mock_first_response)
    mock_first_post.__aexit__ = AsyncMock(return_value=False)

    # Second response (retry): 500 server error
    mock_second_response = AsyncMock()
    mock_second_response.status = 500
    mock_second_response.text = AsyncMock(return_value="Internal Server Error")

    mock_second_post = MagicMock()
    mock_second_post.__aenter__ = AsyncMock(return_value=mock_second_response)
    mock_second_post.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.post = MagicMock(side_effect=[mock_first_post, mock_second_post])

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    # Act
    with (
        patch("aiohttp.ClientSession", return_value=mock_client_session_context),
        patch.object(notifier.limiter, "wait", new_callable=AsyncMock),
    ):
        result = await notifier.send_message(
            "<b>Broken HTML", reply_markup={"inline_keyboard": []}
        )

    # Assert
    assert result is False
    assert mock_session.post.call_count == 2


@pytest.mark.asyncio
async def test_answer_callback_query_handles_non_200_status(
    mock_config: MagicMock,
) -> None:
    """Verifies answer_callback_query returns False when status != 200."""
    # Arrange
    notifier = TelegramNotifier(mock_config)
    mock_response = AsyncMock()
    mock_response.status = 400

    mock_post_context = MagicMock()
    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_context.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.post = MagicMock(return_value=mock_post_context)

    mock_client_session_context = MagicMock()
    mock_client_session_context.__aenter__ = AsyncMock(return_value=mock_session)
    mock_client_session_context.__aexit__ = AsyncMock(return_value=False)

    # Act
    with patch("aiohttp.ClientSession", return_value=mock_client_session_context):
        result = await notifier.answer_callback_query("query_err", "Some Error Text")

    # Assert
    assert result is False


@pytest.mark.asyncio
async def test_answer_callback_query_handles_exception(mock_config: MagicMock) -> None:
    """Verifies answer_callback_query catches exceptions and returns False."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch("aiohttp.ClientSession", side_effect=RuntimeError("Connection timeout")):
        result = await notifier.answer_callback_query("query_exc", "Fail Text")

    # Assert
    assert result is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action, expected_glyph", [("BUY", "🟢 BUY"), ("SELL", "🔴 SELL")]
)
async def test_send_loc_execution_anomaly(
    mock_config: MagicMock, action: str, expected_glyph: str
) -> None:
    """Verifies send_loc_execution_anomaly formats anomaly warnings correctly for BUY and SELL."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Act
        result = await notifier.send_loc_execution_anomaly(
            order_id=4567,
            symbol="MSFT",
            action=action,
            limit_price=Decimal("410.50"),
            close_price=Decimal("409.00"),
            quantity=Decimal("50"),
        )

        # Assert
        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        assert "LOC ANOMALIE: NICHT AUSGEFÜHRT" in message_arg
        assert "MSFT" in message_arg
        assert expected_glyph in message_arg
        assert "$ 410.50" in message_arg
        assert "$ 409.00" in message_arg


@pytest.mark.asyncio
async def test_send_unassigned_position_recovered(mock_config: MagicMock) -> None:
    """Verifies send_unassigned_position_recovered formats synchronization details."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Act
        result = await notifier.send_unassigned_position_recovered(
            symbol="NVDA",
            quantity=Decimal("100"),
            avg_cost=Decimal("120.50"),
            account_id="U123456",
        )

        # Assert
        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        assert "UNASSIGNED POSITION RECOVERED" in message_arg
        assert "NVDA" in message_arg
        assert "U123456" in message_arg
        assert "$ 120.50" in message_arg


@pytest.mark.asyncio
async def test_send_archived_error_alert(mock_config: MagicMock) -> None:
    """Verifies send_archived_error_alert formats archived error file alerts."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Act
        result = await notifier.send_archived_error_alert(
            file_name="orders_2026_09_24.csv.err",
            details="Syntax error on line 4<br>Invalid order type",
        )

        # Assert
        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        assert "ARCHIVIERTE FEHLERDATEI ENTDECKT" in message_arg
        assert "orders_2026_09_24.csv.err" in message_arg
        assert "Syntax error on line 4 Invalid order type" in message_arg


@pytest.mark.asyncio
async def test_send_daily_summary_with_equity_and_negative_pnl(
    mock_config: MagicMock,
) -> None:
    """Verifies send_daily_summary formats equity, cushion, and negative PnL with red emoji."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Act
        result = await notifier.send_daily_summary(
            date_str="2026-09-24",
            total_orders=5,
            filled_orders=3,
            cancelled_orders=2,
            net_pnl=Decimal("-1250.75"),
            commissions=Decimal("12.50"),
            file_status="Erledigt",
            equity=Decimal("250000.00"),
            cushion_pct=Decimal("48.5"),
        )

        # Assert
        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        assert "TAGESABSCHLUSS-BERICHT" in message_arg
        assert "2026-09-24" in message_arg
        assert "🔴" in message_arg
        assert "$ -1,250.75" in message_arg
        assert "Equity:</b> <code>$ 250,000.00</code> • Cushion: 48.5%" in message_arg


@pytest.mark.asyncio
async def test_send_daily_summary_without_equity(mock_config: MagicMock) -> None:
    """Verifies send_daily_summary formats correctly when equity is omitted."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True

        # Act
        result = await notifier.send_daily_summary(
            date_str="2026-09-24",
            total_orders=2,
            filled_orders=2,
            cancelled_orders=0,
            net_pnl=Decimal("150.00"),
            commissions=Decimal("2.00"),
            file_status="Erledigt",
        )

        # Assert
        assert result is True
        mock_send.assert_called_once()
        message_arg = mock_send.call_args[0][0]
        assert "Equity" not in message_arg
        assert "🟢" in message_arg


def test_format_flex_reconciliation_rows() -> None:
    """Verifies that _format_flex_reconciliation_rows formats trade reconciliation rows."""
    from app.services.flex_query.service import ReconciliationReport
    from app.services.notifier import _format_flex_reconciliation_rows

    report = ReconciliationReport(
        account_id="U123456",
        from_date="2026-09-28",
        to_date="2026-09-28",
        total_parsed=10,
        inserted_count=2,
        skipped_duplicate_count=8,
        allocated_to_trades_count=1,
        account_level_count=1,
        total_trade_adjustments_base=Decimal("15.50"),
        total_account_expenses_base=Decimal("2.30"),
        reconciled_trades_count=2,
        settled_trades_count=2,
    )

    rows = _format_flex_reconciliation_rows(report)
    row_keys = [k for k, _ in rows]
    assert "Account" in row_keys
    assert "Trade-Abgleich" in row_keys
    trade_row = next(v for k, v in rows if k == "Trade-Abgleich")
    assert "2 Fills abgeglichen (2 abgewickelt)" in trade_row


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("is_auth_error", "expected_title", "expected_emoji", "expected_detail"),
    [
        (
            True,
            "IBKR FLEX TOKEN ABGELAUFEN / UNGÜLTIG",
            "🚨",
            "IBKR Client Portal",
        ),
        (
            False,
            "IBKR FLEX SYNC FEHLGESCHLAGEN",
            "⚠️",
            "Automatischer Retry",
        ),
    ],
)
async def test_send_flex_sync_error_formats_auth_and_generic_alerts(
    mock_config: MagicMock,
    is_auth_error: bool,
    expected_title: str,
    expected_emoji: str,
    expected_detail: str,
) -> None:
    """Verifies that send_flex_sync_error renders distinct auth and transient alerts."""
    # Arrange
    notifier = TelegramNotifier(mock_config)

    # Act
    with patch.object(notifier, "send_message", new_callable=AsyncMock) as mock_send:
        mock_send.return_value = True
        result = await notifier.send_flex_sync_error(
            error_message="IBKR Flex Auth-Fehler (1012): Token <expired>",
            is_auth_error=is_auth_error,
        )

    # Assert
    assert result is True
    mock_send.assert_called_once()
    sent_text = mock_send.call_args[0][0]
    assert expected_emoji in sent_text
    assert expected_title in sent_text
    assert expected_detail in sent_text
    assert "&lt;expired&gt;" in sent_text
