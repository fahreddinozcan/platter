"""Sends made-up guests: POST /api/guests?n=10 places ten orders, one after the other."""
import json
import random
import threading
import time
import urllib.request

from web import serve

NAMES = "Alma Bora Clara Deniz Emil Freya Gia Hugo Ines Jonas Kaya Lena Milo Nora Omar Pia Quinn Rosa Selim Tara".split()


def send(count):
    menu = json.load(urllib.request.urlopen("http://menu:8000/api/menu", timeout=5))
    for _ in range(count):
        order = {"customer": random.choice(NAMES), "dish_id": random.choice(menu)["id"]}
        try:
            urllib.request.urlopen(urllib.request.Request("http://orders:8000/api/orders", json.dumps(order).encode(), {"Content-Type": "application/json"}), timeout=5)
        except OSError as problem:
            print(f"an order failed: {problem}")
        time.sleep(0.4)


def answer(method, path, query, body):
    if method != "POST" or path != "/api/guests":
        return 404, {"error": "not found"}
    count = max(1, min(50, int(query.get("n", ["10"])[0])))
    threading.Thread(target=send, args=(count,), daemon=True).start()
    return 202, {"guests": count}


serve(answer)
