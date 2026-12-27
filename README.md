# Platter

A small food delivery company as 16 services. Order a dish, or send ten guests, and watch the orders move from the kitchen to the door.

```sh
docker compose up --build   # then open http://localhost:8080
```

| Service | Written in | Does |
|---|---|---|
| `gateway`, `web` | nginx, JavaScript | One address for everything, and the page |
| `menu` | Python | The dishes, from MySQL |
| `orders` | Go | Takes orders, keeps them in MySQL, tells the others through RabbitMQ |
| `kitchen` | Python | Three cooks who take orders from the queue |
| `couriers` | Node | Five couriers. Where they are lies in Redis |
| `tracking` | Node | Tells the page where each courier is |
| `receipts` | Python | Draws a receipt and keeps it in SeaweedFS |
| `reviews` | Node | Stars from the guests, in MongoDB |
| `stats` | Go | Counts all events in Redis |
| `guests` | Python | Made-up guests who order |

**Data:** MySQL, MongoDB, Redis, RabbitMQ and SeaweedFS (`files`).

An order goes this way: `orders` → `kitchen` → `couriers` → `receipts`, each step through RabbitMQ.

The passwords in `compose.yaml` are for this example only. Don't put it on the internet like this.
