"""
Generate synthetic e-commerce data simulating real enterprise sources.
Produces: orders.csv, returns.json, events.json
Run: python3 scripts/generate_data.py
"""

import csv, json, random, uuid
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()
random.seed(42)

# ── Config ──────────────────────────────────────────────
NUM_CUSTOMERS = 500
NUM_PRODUCTS  = 200
NUM_ORDERS    = 5000
NUM_RETURNS   = 600
NUM_EVENTS    = 3000
START_DATE    = datetime(2024, 1, 1)
END_DATE      = datetime(2024, 12, 31)

CATEGORIES = {
    "Electronics": ["Laptop", "Phone", "Tablet", "Headphones", "Camera"],
    "Clothing":    ["T-Shirt", "Jeans", "Jacket", "Shoes", "Dress"],
    "Home":        ["Lamp", "Chair", "Desk", "Pillow", "Blanket"],
    "Sports":      ["Yoga Mat", "Dumbbell", "Shoes", "Bottle", "Bag"],
    "Books":       ["Fiction", "Non-Fiction", "Textbook", "Comic", "Magazine"],
}
SEGMENTS = ["Premium", "Regular", "Occasional", "New"]
REGIONS  = ["Northeast", "Southeast", "Midwest", "West", "Southwest"]

def rand_date_str(start=START_DATE, end=END_DATE):
    delta = end - start
    return (start + timedelta(days=random.randint(0, delta.days))).strftime("%Y-%m-%d %H:%M:%S")

# ── Customers ───────────────────────────────────────────
customers = []
for _ in range(NUM_CUSTOMERS):
    customers.append({
        "customer_id": f"CUST-{str(uuid.uuid4())[:8].upper()}",
        "name":        fake.name(),
        "email":       fake.email(),
        "city":        fake.city(),
        "state":       fake.state_abbr(),
        "region":      random.choice(REGIONS),
        "segment":     random.choice(SEGMENTS),
    })
customer_ids = [c["customer_id"] for c in customers]

# ── Products ────────────────────────────────────────────
products = []
for _ in range(NUM_PRODUCTS):
    cat        = random.choice(list(CATEGORIES.keys()))
    sub        = random.choice(CATEGORIES[cat])
    base_price = round(random.uniform(9.99, 499.99), 2)
    products.append({
        "product_id":   f"PROD-{str(uuid.uuid4())[:8].upper()}",
        "name":         f"{fake.word().capitalize()} {sub}",
        "category":     cat,
        "subcategory":  sub,
        "brand":        fake.company(),
        "unit_cost":    round(base_price * 0.55, 2),
        "list_price":   base_price,
        "is_available": random.choice([True, True, True, False]),
    })
product_ids = [p["product_id"] for p in products]

# ── Orders (CSV) ────────────────────────────────────────
print("Generating orders CSV...")
orders = []
for _ in range(NUM_ORDERS):
    qty        = random.randint(1, 5)
    product    = random.choice(products)
    discount   = round(random.choice([0, 0, 0, 0.05, 0.1, 0.15, 0.2]), 2)
    order_amt  = round(qty * product["list_price"] * (1 - discount), 2)
    orders.append({
        "order_id":       f"ORD-{str(uuid.uuid4())[:8].upper()}",
        "customer_id":    random.choice(customer_ids),
        "product_id":     product["product_id"],
        "order_date":     rand_date_str(),
        "quantity":       qty,
        "unit_price":     product["list_price"],
        "discount_pct":   discount,
        "order_amount":   order_amt,
        "payment_method": random.choice(["Credit Card", "Debit Card", "PayPal", "Gift Card"]),
        "order_status":   random.choice(["Delivered", "Delivered", "Delivered", "Cancelled", "Pending"]),
        "shipping_days":  random.randint(1, 10),
    })

with open("data/raw/orders/orders_2024.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=orders[0].keys())
    writer.writeheader()
    writer.writerows(orders)
print(f"  → {len(orders)} orders written")

# ── Returns (JSON) ──────────────────────────────────────
print("Generating returns JSON...")
delivered   = [o for o in orders if o["order_status"] == "Delivered"]
return_reasons = ["Defective", "Wrong item", "Changed mind", "Arrived late", "Damaged"]
returns = []
for order in random.sample(delivered, min(NUM_RETURNS, len(delivered))):
    order_dt = datetime.strptime(order["order_date"], "%Y-%m-%d %H:%M:%S")
    ret_dt   = order_dt + timedelta(days=random.randint(1, 30))
    returns.append({
        "return_id":     f"RET-{str(uuid.uuid4())[:8].upper()}",
        "order_id":      order["order_id"],
        "return_date":   ret_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "reason":        random.choice(return_reasons),
        "refund_amount": order["order_amount"],
        "return_status": random.choice(["Completed", "Pending", "Rejected"]),
    })
with open("data/raw/returns/returns_2024.json", "w") as f:
    json.dump(returns, f, indent=2)
print(f"  → {len(returns)} returns written")

# ── Events (JSON) ───────────────────────────────────────
print("Generating marketing events JSON...")
event_types = ["page_view", "add_to_cart", "checkout_start", "purchase", "email_open"]
events = []
for _ in range(NUM_EVENTS):
    events.append({
        "event_id":   str(uuid.uuid4()),
        "customer_id": random.choice(customer_ids),
        "event_type":  random.choice(event_types),
        "event_date":  rand_date_str(),
        "product_id":  random.choice(product_ids) if random.random() > 0.3 else None,
        "channel":    random.choice(["organic", "paid_search", "email", "social", None]),
    })
with open("data/raw/events/events_2024.json", "w") as f:
    json.dump(events, f, indent=2)
print(f"  → {len(events)} events written")

print("\n✅ All data generated!")