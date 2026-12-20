import csv
import random
from pathlib import Path

random.seed(42)

products_catalog = [
    ("Electronics", ["Laptop", "Headphones", "Smartphone", "Keyboard", "Mouse"]),
    ("Clothing", ["T-Shirt", "Jeans", "Jacket", "Shoes", "Shirt"]),
    ("Home", ["Table", "Chair", "Lamp", "Sofa", "Bed"]),
    ("Books", ["Python Guide", "Data Engineering", "AI Handbook", "SQL Guide"]),
    ("Sports", ["Football", "Cricket Bat", "Yoga Mat", "Dumbbells"])
]


def generate_products(total_products=200):

    products = []

    for product_number in range(1, total_products + 1):

        category, names = random.choice(products_catalog)

        product = {
            "product_id": f"PROD{product_number:05d}",
            "product_name": random.choice(names),
            "category": category,
            "price": round(random.uniform(199, 99999), 2),
            "stock_quantity": random.randint(0, 500)
        }

        products.append(product)

    return products


def save_products(products):

    output_folder = Path(__file__).parent / "output"
    output_folder.mkdir(parents=True, exist_ok=True)

    output_file = output_folder / "products.csv"

    fieldnames = [
        "product_id",
        "product_name",
        "category",
        "price",
        "stock_quantity"
    ]

    with output_file.open("w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(products)

    print(f"Successfully generated {len(products)} products!")
    print(f"CSV file saved at: {output_file}")


if __name__ == "__main__":

    print("NEXUS AI - PRODUCT DATA GENERATOR")

    products = generate_products(200)

    save_products(products)