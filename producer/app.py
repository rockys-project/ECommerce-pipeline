from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime, timezone
from faker import Faker
import os

# Setup
fake = Faker()
kafka_broker = os.getenv('KAFKA_BROKER', 'localhost:9092')

producer = KafkaProducer(
    bootstrap_servers=kafka_broker,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'order_lines'

PRODUCTS = [
    ("PRD-101", "Wireless Mouse", "Electronics", 19.99),
    ("PRD-102", "Noise-Cancelling Headphones", "Electronics", 89.99),
    ("PRD-103", "Running Shoes", "Apparel", 49.95),
    ("PRD-104", "Smartwatch", "Wearables", 139.99),
    ("PRD-105", "Coffee Mug", "Kitchen", 8.99),
    ("PRD-106", "Bluetooth Speaker", "Audio", 35.50),
    ("PRD-107", "LED Desk Lamp", "Home", 22.49)
]

PAYMENT_METHODS = ["Card", "UPI", "Cash"]
STATUS_OPTIONS = ["Completed", "Pending", "Cancelled"]
CHANNELS = ["Web", "Mobile"]


def generate_order(order_id, timestamp):
    num_items = random.randint(2, 5)
    user_id = f"USR-{random.randint(1000,9999)}"
    payment_method = random.choice(PAYMENT_METHODS)
    status = random.choice(STATUS_OPTIONS)
    channel = random.choice(CHANNELS)
    postcode = fake.postcode()

    order_lines = []
    selected_products = random.sample(PRODUCTS, num_items)

    for product in selected_products:
        quantity = random.randint(1, 4)
        line = {
            "order_id": order_id,
            "user_id": user_id,
            "timestamp": timestamp,
            "product_id": product[0],
            "product_name": product[1],
            "category": product[2],
            "quantity": quantity,
            "price_per_unit": product[3],
            "payment_method": payment_method,
            "delivery_postcode": postcode,
            "status": status,
            "channel": channel
        }
        order_lines.append(line)

    return order_lines


if __name__ == '__main__':
    while True:
        order_id = f"ORD-{random.randint(1000,99999)}"
        timestamp = datetime.now(timezone.utc).isoformat()
        lines = generate_order(order_id, timestamp)

        for line in lines:
            producer.send(TOPIC_NAME, value=line)
            print(f"[SENT] {line}")

        time.sleep(random.uniform(2, 4))
