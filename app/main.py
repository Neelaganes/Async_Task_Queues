import uuid
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI, HTTPException, Request, status

from app.rabbitmq import QUEUE_NAME, RABBITMQ_URL, publish_order
from app.schemas import OrderRequest


@asynccontextmanager
async def lifespan(app: FastAPI):
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel()
    await channel.declare_queue(QUEUE_NAME, durable=True)

    app.state.rabbitmq_connection = connection
    app.state.rabbitmq_channel = channel

    try:
        yield
    finally:
        if not channel.is_closed:
            await channel.close()
        if not connection.is_closed:
            await connection.close()


app = FastAPI(title="Async Order Queue API", lifespan=lifespan)


@app.get("/")
async def home():
    return {"message": "Async Order Queue API is running"}


@app.post("/orders", status_code=status.HTTP_202_ACCEPTED)
async def create_order(order: OrderRequest, request: Request):
    order_id = str(uuid.uuid4())
    order_data = {
        "order_id": order_id,
        **order.model_dump(),
    }

    channel = getattr(request.app.state, "rabbitmq_channel", None)
    if channel is None or channel.is_closed:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="RabbitMQ channel is not available",
        )

    try:
        await publish_order(channel, order_data)
    except aio_pika.exceptions.AMQPError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Failed to publish order to RabbitMQ: {exc}",
        ) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Unexpected error while queuing order: {exc}",
        ) from exc

    return {
        "order_id": order_id,
        "status": "queued",
        "message": "Order received and queued for processing",
    }
