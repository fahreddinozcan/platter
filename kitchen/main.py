"""Three cooks. Each takes an order from the queue, cooks it and says so."""
import json
import os
import threading
import time

import pika

from web import serve


def cook(name):
    while True:
        try:
            link = pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ"]))
            channel = link.channel()
            channel.exchange_declare("platter", "topic", durable=True)
            channel.queue_declare("kitchen", durable=True)
            channel.queue_bind("kitchen", "platter", "order.placed")
            channel.basic_qos(prefetch_count=1)

            def say(event, order):
                channel.basic_publish("platter", event, json.dumps(order), pika.BasicProperties(delivery_mode=2))

            def begin(_, method, __, body):
                order = json.loads(body)
                print(f"{name} cooks {order['dish']} for {order['customer']} ({order['id']})")
                say("order.cooking", order)
                link.sleep(order.get("cook_seconds") or 3)
                say("order.cooked", order)
                channel.basic_ack(method.delivery_tag)

            channel.basic_consume("kitchen", begin)
            print(f"{name} is ready")
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError) as problem:
            print(f"{name} waits for RabbitMQ: {type(problem).__name__}")
            time.sleep(2)


for cook_name in ("Ada", "Ben", "Cem"):
    threading.Thread(target=cook, args=(cook_name,), daemon=True).start()
serve(lambda *_: (404, {"error": "not found"}))
