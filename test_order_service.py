from datetime import datetime
from unittest.mock import Mock, patch
from requests import HTTPError, Timeout
import pytest

from order_service import (
    OrderService,
    Order,
    ProducerException,
)


@pytest.fixture
def repo_mock():
    """
    Мок репозитория заказов (БД).
    """
    return Mock()


@pytest.fixture
def pricing_mock():
    """
    Мок HTTP-клиента сервиса цен.
    """
    return Mock()


@pytest.fixture
def producer_mock():
    """
    Мок брокера сообщений.
    """
    return Mock()


@pytest.fixture
def service(repo_mock, pricing_mock, producer_mock):
    """
    Экземпляр OrderService с замокированными зависимостями.
    """
    return OrderService(repo=repo_mock, pricing=pricing_mock, producer=producer_mock)


def test_create_order_success_sends_event_with_correct_payload(service, repo_mock, pricing_mock, producer_mock, monkeypatch):
    """
    Позитивный сценарий:
    - заказ успешно создаётся
    - событие отправляется в брокер
    - payload и headers корректны
    """
    # мокируем окружение (ORDER_EVENTS_TOPIC)
    monkeypatch.setenv("ORDER_EVENTS_TOPIC", "orders.created")

    # фиксируем время через patch datetime.utcnow
    fixed_now = datetime(2024, 1, 1, 12, 0, 0)

    with patch("order_service.datetime") as dt_mock:
        dt_mock.utcnow.return_value = fixed_now
        dt_mock.side_effect = lambda *args, **kwargs: datetime(*args, **kwargs)

        # мок внешнего HTTP‑сервиса
        pricing_mock.get_price.return_value = 123.45

        # мок репозитория: присваиваем id при сохранении
        def save_side_effect(order: Order):
            return Order(
                id=42,
                user_id=order.user_id,
                amount=order.amount,
                created_at=order.created_at,
            )

        repo_mock.save.side_effect = save_side_effect

        # вызываем сервис
        result = service.create_order(user_id=10)

    # проверяем, что заказ вернулся с нужными полями
    assert result.id == 42
    assert result.user_id == 10
    assert result.amount == 123.45
    assert result.created_at == fixed_now

    # проверяем, что репозиторий вызывался
    repo_mock.save.assert_called_once()
    pricing_mock.get_price.assert_called_once_with(10)

    # проверяем, что продюсер вызван с правильными аргументами
    producer_mock.send.assert_called_once()
    args, kwargs = producer_mock.send.call_args

    assert kwargs["topic"] == "orders.created"
    assert kwargs["key"] == "42"

    event = kwargs["payload"]
    headers = kwargs["headers"]

    assert event["type"] == "OrderCreatedEvent"
    assert event["payload"]["orderId"] == 42
    assert event["payload"]["userId"] == 10
    assert event["payload"]["amount"] == 123.45
    assert event["payload"]["createdAt"] == fixed_now.isoformat()

    assert headers["x-event-type"] == "OrderCreatedEvent"
    assert headers["x-source"] == "order-service"


def test_create_order_producer_exception_bubbles_up(service, repo_mock, pricing_mock, producer_mock, monkeypatch):
    """
    Негативный сценарий:
    ошибка брокера сообщений должна пробрасываться наружу.
    """
    monkeypatch.setenv("ORDER_EVENTS_TOPIC", "orders.created")

    pricing_mock.get_price.return_value = 50.0

    repo_mock.save.return_value = Order(
        id=100,
        user_id=1,
        amount=50.0,
        created_at=datetime(2024, 1, 1, 0, 0, 0),
    )

    producer_mock.send.side_effect = ProducerException("broker unavailable")

    with pytest.raises(ProducerException):
        service.create_order(user_id=1)

    # убеждаемся, что до продюсера дошли
    producer_mock.send.assert_called_once()


def test_create_order_http_error(service, repo_mock, pricing_mock, producer_mock, monkeypatch):
    """
    Негативный сценарий:
    ошибка HTTP-сервиса цен.
    """
    monkeypatch.setenv("ORDER_EVENTS_TOPIC", "orders.created")

    pricing_mock.get_price.side_effect = HTTPError("500 server error")

    with pytest.raises(HTTPError):
        service.create_order(user_id=1)

    # репозиторий и продюсер не должны вызываться
    repo_mock.save.assert_not_called()
    producer_mock.send.assert_not_called()


def test_create_order_http_timeout(service, repo_mock, pricing_mock, producer_mock, monkeypatch):
    """
    Негативный сценарий:
    таймаут HTTP-запроса.
    """
    monkeypatch.setenv("ORDER_EVENTS_TOPIC", "orders.created")

    pricing_mock.get_price.side_effect = Timeout("request timed out")

    with pytest.raises(Timeout):
        service.create_order(user_id=1)

    repo_mock.save.assert_not_called()
    producer_mock.send.assert_not_called()


def test_create_order_db_error(service, repo_mock, pricing_mock, producer_mock, monkeypatch):
    """
    Негативный сценарий:
    ошибка сохранения в БД.
    """
    monkeypatch.setenv("ORDER_EVENTS_TOPIC", "orders.created")

    pricing_mock.get_price.return_value = 10.0

    repo_mock.save.side_effect = RuntimeError("db failure")

    with pytest.raises(RuntimeError):
        service.create_order(user_id=1)

    producer_mock.send.assert_not_called()


