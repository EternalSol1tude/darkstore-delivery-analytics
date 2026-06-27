"""
Генератор событий для Darkstore Delivery платформы.

Эмулирует два потока в Kafka:
  * orders   — события жизненного цикла заказа
               (created -> assigned -> picking -> delivering -> delivered/cancelled)
  * couriers — события смены статуса курьера (free / busy / offline)

Ключ сообщения = darkstore_id, чтобы события одного дарксторa попадали
в одну партицию (сохраняется порядок в рамках точки).

Параметры берутся из env (см. .env / .env.example).
"""
import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

fake = Faker()

# --- конфигурация из окружения ---------------------------------------------
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "orders")
TOPIC_COURIERS = os.getenv("KAFKA_TOPIC_COURIERS", "couriers")

ORDERS_PER_SEC = float(os.getenv("GEN_ORDERS_PER_SEC", "20"))
COURIERS_COUNT = int(os.getenv("GEN_COURIERS_COUNT", "120"))
DARKSTORES_COUNT = int(os.getenv("GEN_DARKSTORES_COUNT", "8"))

# Жизненный цикл заказа: статус -> (следующий статус, мин/макс секунд до перехода)
ORDER_FLOW = {
    "created":    ("assigned",   (2, 8)),
    "assigned":   ("picking",    (5, 20)),
    "picking":    ("delivering", (20, 90)),
    "delivering": ("delivered",  (120, 600)),
}
CANCEL_PROB = 0.05  # доля заказов, отменяемых до доставки

_running = True


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_producer() -> KafkaProducer:
    """Продюсер с ретраями — переживает кратковременную недоступность брокера."""
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=5,
                linger_ms=50,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[generator] Kafka недоступна ({exc}); повтор через 3с", flush=True)
            time.sleep(3)


class Courier:
    """Простой стейт-машина курьера: free <-> busy, иногда offline."""

    def __init__(self, courier_id: str, darkstore_id: str):
        self.courier_id = courier_id
        self.darkstore_id = darkstore_id
        self.status = "free"
        self.next_change = time.time() + random.uniform(5, 30)

    def maybe_transition(self, now: float):
        if now < self.next_change:
            return None
        # переход состояния
        if self.status == "free":
            self.status = random.choices(["busy", "offline"], weights=[0.85, 0.15])[0]
        elif self.status == "busy":
            self.status = "free"
        else:  # offline
            self.status = "free"
        self.next_change = now + random.uniform(20, 180)
        return {
            "courier_id": self.courier_id,
            "darkstore_id": self.darkstore_id,
            "status": self.status,
            "event_ts": _now_iso(),
        }


class Order:
    """Заказ с запланированным следующим переходом статуса."""

    def __init__(self, darkstore_id: str):
        self.order_id = str(uuid.uuid4())
        self.darkstore_id = darkstore_id
        self.created_at = _now_iso()
        self.items_count = random.randint(1, 15)
        self.status = "created"
        self._schedule_next()

    def _schedule_next(self):
        nxt = ORDER_FLOW.get(self.status)
        if nxt is None:
            self.next_change = None
            return
        _, (lo, hi) = nxt
        self.next_change = time.time() + random.uniform(lo, hi)

    def is_terminal(self) -> bool:
        return self.status in ("delivered", "cancelled")

    def event(self) -> dict:
        return {
            "order_id": self.order_id,
            "darkstore_id": self.darkstore_id,
            "created_at": self.created_at,
            "status": self.status,
            "items_count": self.items_count,
            "event_ts": _now_iso(),
        }

    def advance(self, now: float):
        if self.next_change is None or now < self.next_change:
            return None
        if self.status == "created" and random.random() < CANCEL_PROB:
            self.status = "cancelled"
            self.next_change = None
            return self.event()
        nxt = ORDER_FLOW.get(self.status)
        if nxt is None:
            self.next_change = None
            return None
        self.status = nxt[0]
        self._schedule_next()
        return self.event()


def _shutdown(*_):
    global _running
    _running = False
    print("[generator] получен сигнал завершения", flush=True)


def main():
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    producer = build_producer()
    darkstores = [f"ds_{i:03d}" for i in range(1, DARKSTORES_COUNT + 1)]
    couriers = [
        Courier(f"cur_{i:04d}", random.choice(darkstores))
        for i in range(1, COURIERS_COUNT + 1)
    ]
    active_orders: list[Order] = []

    print(
        f"[generator] старт: {ORDERS_PER_SEC} заказов/с, "
        f"{COURIERS_COUNT} курьеров, {DARKSTORES_COUNT} дарксторов -> {BROKER}",
        flush=True,
    )

    tick = 0.2  # шаг симуляции, секунд
    orders_budget = 0.0
    while _running:
        now = time.time()

        # 1) рождаем новые заказы по пуассоновскому темпу
        orders_budget += ORDERS_PER_SEC * tick
        while orders_budget >= 1:
            ds = random.choice(darkstores)
            order = Order(ds)
            active_orders.append(order)
            producer.send(TOPIC_ORDERS, key=ds, value=order.event())
            orders_budget -= 1

        # 2) продвигаем жизненный цикл существующих заказов
        still_active = []
        for order in active_orders:
            evt = order.advance(now)
            if evt is not None:
                producer.send(TOPIC_ORDERS, key=order.darkstore_id, value=evt)
            if not order.is_terminal():
                still_active.append(order)
        active_orders = still_active

        # 3) меняем статусы курьеров
        for courier in couriers:
            evt = courier.maybe_transition(now)
            if evt is not None:
                producer.send(TOPIC_COURIERS, key=courier.darkstore_id, value=evt)

        time.sleep(tick)

    producer.flush()
    producer.close()
    print("[generator] остановлен", flush=True)


if __name__ == "__main__":
    main()
