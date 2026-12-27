"""Draws a receipt for each delivered order and keeps it in SeaweedFS, a store for files."""
import json
import os
import threading
import time
from html import escape
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pika

from web import serve

FILES = os.environ["FILES"] + "/receipts/"


def draw(order):
    lines = [("Order", order["id"]), ("Guest", order["customer"]), ("Dish", order["dish"]), ("Courier", order.get("courier", "")),
             ("Total", f"{order['price_cents'] / 100:.2f} EUR")]
    rows = "".join(f'<text x="24" y="{96 + 28 * i}" fill="#777">{escape(k)}</text><text x="276" y="{96 + 28 * i}" text-anchor="end">{escape(str(v))}</text>'
                   for i, (k, v) in enumerate(lines))
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="300" height="250" font-family="monospace" font-size="14">'
            f'<rect width="300" height="250" fill="#fffdf7" stroke="#ddd"/><text x="150" y="46" text-anchor="middle" font-size="22">Platter</text>{rows}</svg>').encode()


def work():
    while True:
        try:
            channel = pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ"])).channel()
            channel.exchange_declare("platter", "topic", durable=True)
            channel.queue_declare("receipts", durable=True)
            channel.queue_bind("receipts", "platter", "order.delivered")
            print("ready")
            for method, _, body in channel.consume("receipts"):
                order = json.loads(body)
                urlopen(Request(FILES + order["id"] + ".svg", draw(order), {"Content-Type": "image/svg+xml"}, method="PUT"), timeout=10).close()
                print(f"receipt for {order['id']} stored")
                channel.basic_ack(method.delivery_tag)
        except Exception as problem:
            print(f"waits for RabbitMQ or the files: {type(problem).__name__}")
            time.sleep(2)


def answer(method, path, query, body):
    name = path.removeprefix("/api/receipts/")
    if not name.removesuffix(".svg").isalnum():
        return 404, {"error": "not found"}
    try:
        with urlopen(FILES + name, timeout=5) as found:
            return 200, found.read(), "image/svg+xml"
    except HTTPError as problem:
        if problem.code != 404:
            raise
        return 404, {"error": "no receipt yet"}


threading.Thread(target=work, daemon=True).start()
serve(answer)
