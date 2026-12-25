import json
import aio_pika

RABBITMQ_URL = "amqp://guest:guest@localhost/"
QUEUE_NAME = "orders"


async def publish_order(
    channel: aio_pika.abc.AbstractChannel,
    order_data: dict,
) -> None:
    message = aio_pika.Message(
        body=json.dumps(order_data).encode("utf-8"),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        content_type="application/json",
    )

    await channel.default_exchange.publish(
        message,
        routing_key=QUEUE_NAME,
    )
    print("order placed successfully")
