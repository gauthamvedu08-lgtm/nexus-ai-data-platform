import csv
import os

BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, "output")


def load_csv(filename):
    path = os.path.join(OUTPUT_DIR, filename)

    with open(path, "r", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def validate_data():
    customers = load_csv("customers.csv")
    products = load_csv("products.csv")
    orders = load_csv("orders.csv")
    payments = load_csv("payments.csv")

    errors = []

    print("\n========== NEXUS AI DATA QUALITY REPORT ==========\n")

    # 1. Duplicate ID checks
    customer_ids = [c["customer_id"] for c in customers]
    product_ids = [p["product_id"] for p in products]
    order_ids = [o["order_id"] for o in orders]

    if len(customer_ids) != len(set(customer_ids)):
        errors.append("Duplicate customer IDs found")

    if len(product_ids) != len(set(product_ids)):
        errors.append("Duplicate product IDs found")

    if len(order_ids) != len(set(order_ids)):
        errors.append("Duplicate order IDs found")

    # 2. Missing field checks
    datasets = {
        "Customers": customers,
        "Products": products,
        "Orders": orders,
        "Payments": payments
    }

    for name, records in datasets.items():
        for row_number, record in enumerate(records, start=2):
            for field, value in record.items():
                if value is None or not value.strip():
                    errors.append(
                        f"{name}: Missing {field} at row {row_number}"
                    )

    # 3. Foreign key checks
    valid_customer_ids = set(customer_ids)
    valid_product_ids = set(product_ids)

    for order in orders:
        if order["customer_id"] not in valid_customer_ids:
            errors.append(
                f"Invalid customer ID in order {order['order_id']}"
            )

        if order["product_id"] not in valid_product_ids:
            errors.append(
                f"Invalid product ID in order {order['order_id']}"
            )

    # 4. Payment amount checks
    for payment in payments:
        try:
            amount = float(payment["payment_amount"])

            if amount <= 0:
                errors.append(
                    f"Invalid payment amount: {payment['payment_id']}"
                )
        except ValueError:
            errors.append(
                f"Non-numeric payment amount: {payment['payment_id']}"
            )

    # 5. Payment order reference checks
    valid_order_ids = set(order_ids)

    for payment in payments:
        if payment["order_id"] not in valid_order_ids:
            errors.append(
                f"Invalid order reference in payment {payment['payment_id']}"
            )

    # Report
    print(f"Customers checked: {len(customers)}")
    print(f"Products checked:  {len(products)}")
    print(f"Orders checked:    {len(orders)}")
    print(f"Payments checked:  {len(payments)}")

    print(f"\nTotal data quality issues: {len(errors)}")

    if errors:
        for error in errors:
            print("ERROR:", error)
        print("\nDATA QUALITY STATUS: FAILED")
    else:
        print("\nDATA QUALITY STATUS: PASSED")
        print("All validation checks completed successfully.")


if __name__ == "__main__":
    validate_data()