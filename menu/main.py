"""The menu, from MySQL."""
import os
import re

import pymysql

from web import serve

USER, PASSWORD, HOST, PORT, NAME = re.fullmatch(r"(.+):(.+)@(.+):(\d+)/(.+)", os.environ["MYSQL"]).groups()


def answer(method, path, query, body):
    if path != "/api/menu":
        return 404, {"error": "not found"}
    with pymysql.connect(host=HOST, port=int(PORT), user=USER, password=PASSWORD, database=NAME, charset="utf8mb4",
                         cursorclass=pymysql.cursors.DictCursor) as db, db.cursor() as cursor:
        cursor.execute("SELECT id, name, icon, price_cents, cook_seconds FROM dishes ORDER BY id")
        return 200, cursor.fetchall()


serve(answer)
