from dataclasses import dataclass
from datetime import datetime
import os
import json
import requests


class ProducerException(Exception):
    """
    Исключение, выбрасываемое при ошибке публикации события
    в брокер сообщений.
    """
    pass


@dataclass
class Order:
    """
    Доменная модель заказа.

    :param id: Идентификатор заказа
    :param user_id: Идентификатор пользователя
    :param amount: Сумма заказа
    :param created_at: Дата и время создания заказа
    """
    id: int
    user_id: int
    amount: float
    created_at: datetime


class OrderRepository:
    """Слой репозиториев — в реальности работал бы с БД."""

    def save(self, order: Order) -> Order:
        """
        Сохраняет заказ в базе данных.

        :param order: Заказ для сохранения
        :return: Сохранённый заказ с заполненным id
        """
        raise NotImplementedError


class PricingClient:
    """
    HTTP-клиент для обращения к внешнему сервису ценообразования.
    """

    def __init__(self, base_url: str):
        self.base_url = base_url

    def get_price(self, user_id: int) -> float:
        """
        Получает цену заказа для пользователя через REST API.

        :param user_id: Идентификатор пользователя
        :return: Цена заказа
        :raises HTTPError: при ошибке ответа сервера
        :raises Timeout: при превышении таймаута
        """
        resp = requests.get(f"{self.base_url}/price", params={"userId": user_id}, timeout=2)
        resp.raise_for_status()
        data = resp.json()
        return data["price"]


class EventProducer:
    """Абстракция над брокером сообщений."""

    def send(self, topic: str, key: str, payload: dict, headers: dict | None = None) -> None:
        """
        Отправляет событие в очередь сообщений.

        :param topic: Название топика
        :param key: Ключ сообщения
        :param payload: Тело события
        :param headers: Заголовки сообщения
        :raises ProducerException: при ошибке публикации
        """
        raise NotImplementedError


class OrderService:
    """
    Сервис бизнес-логики для создания заказов
    и публикации событий в шину сообщений.
    """
    def __init__(self, repo: OrderRepository, pricing: PricingClient, producer: EventProducer):
        self.repo = repo
        self.pricing = pricing
        self.producer = producer

    def create_order(self, user_id: int) -> Order:
        """
        Создаёт заказ, сохраняет его в БД
        и публикует событие OrderCreatedEvent.

        :param user_id: Идентификатор пользователя
        :return: Созданный заказ
        :raises HTTPError: ошибка внешнего API
        :raises Timeout: таймаут HTTP-запроса
        :raises RuntimeError: ошибка БД
        :raises ProducerException: ошибка брокера сообщений
        """
        # читаем конфиг из окружения (мокируем в тестах)
        topic = os.getenv("ORDER_EVENTS_TOPIC", "orders.default")

        # текущее время (можно мокировать datetime)
        now = datetime.utcnow()

        # внешний HTTP‑сервис
        price = self.pricing.get_price(user_id)

        order = Order(id=0, user_id=user_id, amount=price, created_at=now)

        # сохраняем в БД (репозиторий)
        saved = self.repo.save(order)

        # формируем событие
        event = {
            "type": "OrderCreatedEvent",
            "payload": {
                "orderId": saved.id,
                "userId": saved.user_id,
                "amount": saved.amount,
                "createdAt": saved.created_at.isoformat(),
            },
        }
        headers = {
            "x-event-type": "OrderCreatedEvent",
            "x-source": "order-service",
        }

        try:
            self.producer.send(
                topic=topic,
                key=str(saved.id),
                payload=event,
                headers=headers,
            )
        except ProducerException as e:
            # тут можно логировать, ретраить, помечать заказ как "pending"
            # для примера просто пробрасываем дальше
            raise

        return saved
