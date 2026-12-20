import csv
import os
import random
from datetime import date, timedelta

BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, "output")

CUSTOMER_FILE = os.path.join(OUTPUT_DIR, "customers.csv")
PRODUCT_FILE = os.path.join(OUTPUT_DIR, "products.csv")
ORDER_FILE = os.path.join(OUTPUT_DIR, "orders.csv")


def load_csv(file_path):
    with open(file_path, "r", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def generate_orders(total=2000):
    customers = load_csv(CUSTOMER_FILE)
    products = load_csv(PRODUCT_FILE)

    orders = []

    for i in range(1, total + 1):
        customer = random.choice(customers)
        product = random.choice(products)

        quantity = random.randint(1, 5)
        unit_price = float(product["price"])
        order_date = date.today() - timedelta(
            days=random.randint(0, 365)
        )

        orders.append({
            "order_id": f"ORD{i:06d}",
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": round(quantity * unit_price, 2),
            "order_date": order_date.isoformat(),
            "order_status": random.choice([
                "PLACED",
                "SHIPPED",
                "DELIVERED",
                "CANCELLED"
            ])
        })

    return orders


def save_orders(orders):
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    fieldnames = list(orders[0].keys())

    with open(ORDER_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(orders)

    print(f"Successfully generated {len(orders)} orders!")
    print(f"CSV saved at: {ORDER_FILE}")


if __name__ == "__main__":
    print("NEXUS AI - ORDER DATA GENERATOR")

    order_data = generate_orders(2000)
    save_orders(order_data)