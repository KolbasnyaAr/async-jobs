
import os
import json
import uuid
import threading
import time

import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from contextlib import asynccontextmanager

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# Хранилище задач в оперативной памяти
jobs = {}
jobs_lock = threading.Lock()


# Подключение к RabbitMQ
def connect():
    return pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )


# Получение результатов из очереди results
def listen_results():
    while True:
        try:
            connection = connect()
            channel = connection.channel()

            channel.queue_declare(
                queue="results", durable=True
            )

            def callback(ch, method, properties, body):
                event = json.loads(body)
                job_id = event["id"]

                with jobs_lock:
                    if job_id in jobs:
                        if jobs[job_id]["status"] != "DONE":
                            jobs[job_id].update({
                                "status": "DONE",
                                "result": event["result"],
                                "completedAt": event["completedAt"]
                            })

                print(f"Получен результат: {job_id}", flush=True)

                ch.basic_ack(
                    delivery_tag=method.delivery_tag
                )

            channel.basic_consume(
                queue="results",
                on_message_callback=callback,
                auto_ack=False
            )

            channel.start_consuming()

        except Exception as error:
            print(f"Ошибка подключения: {error}", flush=True)
            time.sleep(2)


# Запуск слушателя в фоновом потоке
@asynccontextmanager
async def lifespan(app: FastAPI):
    thread = threading.Thread(
        target=listen_results,
        daemon=True
    )
    thread.start()
    yield


app = FastAPI(
    title="Async Jobs API",
    lifespan=lifespan
)


# Формат входных данных
class JobRequest(BaseModel):
    text: str


# Приём новой задачи
@app.post("/jobs", status_code=202)
def create_job(request: JobRequest):
    job_id = str(uuid.uuid4())

    task = {
        "id": job_id,
        "text": request.text
    }

    with jobs_lock:
        jobs[job_id] = {
            "id": job_id,
            "status": "ACCEPTED",
            "result": None
        }

    try:
        with connect() as connection:
            channel = connection.channel()

            channel.queue_declare(
                queue="tasks", durable=True
            )

            channel.confirm_delivery()

            channel.basic_publish(
                exchange="",
                routing_key="tasks",
                body=json.dumps(task),
                properties=pika.BasicProperties(
                    delivery_mode=2
                ),
                mandatory=True
            )

    except pika.exceptions.AMQPError:
        with jobs_lock:
            jobs.pop(job_id, None)

        raise HTTPException(
            status_code=503,
            detail="RabbitMQ unavailable"
        )

    return {
        "id": job_id,
        "status": "ACCEPTED"
    }


# Получение статуса задачи
@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    with jobs_lock:
        if job_id not in jobs:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        return jobs[job_id].copy()
