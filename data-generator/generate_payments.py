import csv
import os
import random
from datetime import date

BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, "output")

ORDER_FILE = os.path.join(OUTPUT_DIR, "orders.csv")
PAYMENT_FILE = os.path.join(OUTPUT_DIR, "payments.csv")


def generate_payments():
    with open(ORDER_FILE, "r", encoding="utf-8") as file:
        orders = list(csv.DictReader(file))

    payments = []

    for order in orders:
        order_status = order["order_status"]

        if order_status == "CANCELLED":
            payment_status = random.choice(["FAILED", "REFUNDED"])
        else:
            payment_status = random.choice([
                "SUCCESS",
                "SUCCESS",
                "SUCCESS",
                "FAILED",
                "PENDING"
            ])

        payments.append({
            "payment_id": f"PAY{len(payments) + 1:06d}",
            "order_id": order["order_id"],
            "payment_method": random.choice([
                "UPI",
                "CREDIT_CARD",
                "DEBIT_CARD",
                "NET_BANKING"
            ]),
            "payment_amount": order["total_amount"],
            "payment_status": payment_status,
            "payment_date": date.today().isoformat()
        })

    return payments


def save_payments(payments):
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    with open(PAYMENT_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=payments[0].keys()
        )
        writer.writeheader()
        writer.writerows(payments)

    print(f"Successfully generated {len(payments)} payment records!")
    print(f"CSV saved at: {PAYMENT_FILE}")


if __name__ == "__main__":
    print("NEXUS AI - PAYMENT DATA GENERATOR")

    payment_data = generate_payments()
    save_payments(payment_data)