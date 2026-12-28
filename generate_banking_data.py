import csv
import random

# Fixed seed: every run makes the same data, so counts always match.
random.seed(42)

TOTAL_TRANSACTIONS = 300000
TOTAL_CUSTOMERS = 20000
DUPLICATE_ROWS = 500
BLANK_ACCOUNT_ROWS = 300
NEGATIVE_AMOUNT_ROWS = 200

cities = ["Hyderabad", "HYD", "hyderabad", "Mumbai", "BOM",
          "Delhi", "DEL", "Bengaluru", "BLR", "Chennai"]
channels = ["UPI", "NEFT", "ATM", "CARD"]
account_types = ["Savings", "Current"]

customers = []
for i in range(1, TOTAL_CUSTOMERS + 1):
    customers.append({
        "account_number": f"ACC{100000 + i}",
        "customer_name": f"Customer {i}",
        "account_type": random.choice(account_types),
        "home_city": random.choice(["Hyderabad", "Mumbai", "Delhi",
                                     "Bengaluru", "Chennai"]),
    })

with open("customers.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=customers[0].keys())
    writer.writeheader()
    writer.writerows(customers)

print(f"customers.csv ready: {len(customers)} customers")

transactions = []
for i in range(1, TOTAL_TRANSACTIONS + 1):
    day = random.randint(1, 23)
    date_format = i % 3
    if date_format == 0:
        txn_date = f"2026-12-{day:02d}"
    elif date_format == 1:
        txn_date = f"{day:02d}/12/2026"
    else:
        txn_date = f"{day:02d}-Dec-2026"

    transactions.append({
        "transaction_id": f"TXN{i:07d}",
        "account_number": random.choice(customers)["account_number"],
        "transaction_date": txn_date,
        "transaction_type": random.choice(["CREDIT", "DEBIT"]),
        "amount": round(random.uniform(100, 500000), 2),
        "branch_city": random.choice(cities),
        "channel": random.choice(channels),
    })

for row in transactions[:BLANK_ACCOUNT_ROWS]:
    row["account_number"] = ""
for row in transactions[BLANK_ACCOUNT_ROWS:
                        BLANK_ACCOUNT_ROWS + NEGATIVE_AMOUNT_ROWS]:
    row["amount"] = -abs(row["amount"])

transactions.extend(transactions[1000:1000 + DUPLICATE_ROWS])

with open("transactions_2026_12_23.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=transactions[0].keys())
    writer.writeheader()
    writer.writerows(transactions)

print(f"transactions_2026_12_23.csv ready: {len(transactions)} rows")
print(f"  duplicates added      : {DUPLICATE_ROWS}")
print(f"  blank account_number  : {BLANK_ACCOUNT_ROWS}")
print(f"  negative amount       : {NEGATIVE_AMOUNT_ROWS}")
print("Expected after Glue cleaning: "
      f"{len(transactions) - DUPLICATE_ROWS - BLANK_ACCOUNT_ROWS - NEGATIVE_AMOUNT_ROWS} silver rows")