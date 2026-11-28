
import os
import json
import time
from datetime import datetime, timezone

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


# Обработка полученной задачи
def process_task(ch, method, properties, body):
    task = json.loads(body)
    job_id = task["id"]

    print(f"Начата обработка задачи: {job_id}", flush=True)

    # Имитация длительной обработки
    time.sleep(3)

    # Преобразование текста
    result = task["text"].upper()

    # Формирование события о завершении
    event = {
        "event": "JobCompleted",
        "id": job_id,
        "result": result,
        "completedAt": datetime.now(timezone.utc).isoformat()
    }

    # Отправка результата в очередь results
    ch.basic_publish(
        exchange="",
        routing_key="results",
        body=json.dumps(event),
        properties=pika.BasicProperties(
            delivery_mode=2
        ),
        mandatory=True
    )

    # Подтверждение успешной обработки задачи
    ch.basic_ack(delivery_tag=method.delivery_tag)

    print(f"Задача выполнена: {job_id}", flush=True)
    print(f"Результат: {result}", flush=True)


# Подключение к RabbitMQ
def main():
    while True:
        connection = None

        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=RABBITMQ_HOST
                )
            )

            channel = connection.channel()

            # Создание очередей
            channel.queue_declare(
                queue="tasks", durable=True
            )

            channel.queue_declare(
                queue="results", durable=True
            )

            # Получение одной задачи за раз
            channel.basic_qos(prefetch_count=1)

            # Подтверждение публикации результата
            channel.confirm_delivery()

            # Подписка на очередь tasks
            channel.basic_consume(
                queue="tasks",
                on_message_callback=process_task,
                auto_ack=False
            )

            print("Ожидание задач...", flush=True)

            channel.start_consuming()

        except Exception as error:
            print(f"Ошибка: {error}", flush=True)

        finally:
            if connection and connection.is_open:
                connection.close()

        time.sleep(2)


if __name__ == "__main__":
    main()
