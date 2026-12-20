
import csv
import random
from datetime import date, timedelta
from pathlib import Path

# Make generated data reproducible
random.seed(42)

# Customer data
first_names = [
    "Arun", "Priya", "Rahul", "Sneha", "Karthik",
    "Ananya", "Vijay", "Divya", "Rohan", "Meena"
]

last_names = [
    "Kumar", "Sharma", "Reddy", "Iyer", "Patel",
    "Singh", "Nair", "Rao", "Das", "Verma"
]

cities = [
    "Chennai", "Bangalore", "Hyderabad",
    "Mumbai", "Delhi", "Pune", "Coimbatore"
]

# Generate a random registration date
def random_registration_date():
    start_date = date(2022, 1, 1)
    end_date = date(2026, 12, 20)

    days = (end_date - start_date).days
    random_days = random.randint(0, days)

    return start_date + timedelta(days=random_days)


# Generate customers
def generate_customers(total_customers=1000):

    customers = []

    for customer_number in range(1, total_customers + 1):

        first_name = random.choice(first_names)
        last_name = random.choice(last_names)

        customer = {
            "customer_id": f"CUST{customer_number:05d}",
            "first_name": first_name,
            "last_name": last_name,
            "email": (
                f"{first_name.lower()}."
                f"{last_name.lower()}{customer_number}@example.com"
            ),
            "city": random.choice(cities),
            "registration_date": random_registration_date().isoformat()
        }

        customers.append(customer)

    return customers


# Save customer data as CSV
def save_customers(customers):

    output_folder = Path(__file__).parent / "output"
    output_folder.mkdir(parents=True, exist_ok=True)

    output_file = output_folder / "customers.csv"

    with output_file.open("w", newline="", encoding="utf-8") as file:

        fieldnames = [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "registration_date"
        ]

        writer = csv.DictWriter(file, fieldnames=fieldnames)

        writer.writeheader()
        writer.writerows(customers)

    print(f"Successfully generated {len(customers)} customers!")
    print(f"CSV file saved at: {output_file}")


# Main execution
if __name__ == "__main__":

    print("NEXUS AI - CUSTOMER DATA GENERATOR")

    customers = generate_customers(1000)

    save_customers(customers)
