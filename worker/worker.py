import asyncio
import json

import aio_pika

RABBITMQ_URL = "amqp://guest:guest@localhost/"
QUEUE_NAME = "orders"


async def process_order(message: aio_pika.abc.AbstractIncomingMessage) -> None:
    async with message.process():
        order_data = json.loads(message.body.decode("utf-8"))
        order_id = order_data.get("order_id", "unknown")
        print(f"Processing order {order_id}: ")
        print(f"customer name: {order_data['customer_name']}")
        print(f"product name: {order_data['product_name']}")
        print(f"quantity: {order_data['quantity']}")
        await asyncio.sleep(5)

        print(f"Success: order {order_id} processed")


async def main() -> None:
    connection = await aio_pika.connect_robust(RABBITMQ_URL)

    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)

        queue = await channel.declare_queue(QUEUE_NAME, durable=True)
        await queue.consume(process_order)

        print(f"Worker started. Waiting for orders on queue '{QUEUE_NAME}'...")
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Worker stopped.")
