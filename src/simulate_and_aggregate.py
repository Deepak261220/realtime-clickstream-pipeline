"""
Realtime clickstream pipeline - local simulation and aggregation.

Pure Python (standard library only), fixed seed, fully reproducible.

What it does:
  1. Simulates e-commerce clickstream events for 500 sessions:
     page_view -> product_view -> add_to_cart -> checkout -> purchase
  2. Writes the raw events to data/sample/clickstream_events.csv
     (synthetic data, generated for portfolio demonstration only)
  3. Aggregates funnel KPIs: conversion by stage, active users,
     events per minute and per hour, top products and top pages
  4. Writes KPI outputs to output/ and a self-contained dashboard.html
  5. Prints a KPI summary to the console

This is the local stand-in for the production design described in
README.md: Event Hub / Kafka -> Spark Structured Streaming ->
Delta Lake Bronze / Silver / Gold -> dashboard.

Run:
    python3 src/simulate_and_aggregate.py
"""

import csv
import json
import random
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 42
NUM_SESSIONS = 500
# Fixed simulation window so every run produces identical timestamps.
WINDOW_START = datetime(2026, 12, 18, 8, 0, 0, tzinfo=timezone.utc)
WINDOW_MINUTES = 360  # 6 hours of traffic, 08:00 to 14:00 UTC

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EVENTS_CSV = PROJECT_ROOT / "data" / "sample" / "clickstream_events.csv"
OUTPUT_DIR = PROJECT_ROOT / "output"
DASHBOARD_HTML = PROJECT_ROOT / "dashboard.html"

FUNNEL_STAGES = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]

# Funnel transition probabilities (share of sessions reaching the next stage).
P_PRODUCT_VIEW = 0.72
P_ADD_TO_CART = 0.48
P_CHECKOUT = 0.62
P_PURCHASE = 0.78

PRODUCTS = [
    ("P001", "Wireless Noise-Cancelling Headphones", "Electronics", 129.99),
    ("P002", "Mechanical Keyboard", "Electronics", 89.50),
    ("P003", "4K USB-C Monitor", "Electronics", 349.99),
    ("P004", "Running Shoes", "Footwear", 119.95),
    ("P005", "Trail Backpack 25L", "Outdoors", 74.99),
    ("P006", "Insulated Water Bottle", "Outdoors", 24.95),
    ("P007", "Ceramic Pour-Over Coffee Set", "Home", 54.00),
    ("P008", "Smart LED Desk Lamp", "Home", 42.99),
    ("P009", "Organic Cotton Hoodie", "Apparel", 64.00),
    ("P010", "Slim-Fit Denim Jeans", "Apparel", 58.50),
    ("P011", "Bluetooth Speaker", "Electronics", 79.99),
    ("P012", "Yoga Mat Pro", "Fitness", 39.95),
]

LANDING_PAGES = ["/", "/home", "/deals", "/category/electronics",
                 "/category/apparel", "/category/outdoors", "/search"]
DEVICES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.58, 0.34, 0.08]
TRAFFIC_SOURCES = ["organic_search", "paid_search", "social", "email", "direct"]
SOURCE_WEIGHTS = [0.34, 0.24, 0.18, 0.10, 0.14]

EVENT_FIELDS = [
    "event_id", "event_timestamp", "session_id", "user_id", "event_type",
    "page_url", "product_id", "product_name", "product_category",
    "price_usd", "quantity", "revenue_usd", "device_type",
    "traffic_source", "country",
]


def simulate_events(rng):
    """Generate clickstream events for NUM_SESSIONS sessions."""
    events = []
    event_seq = 0

    def add_event(ts, session_id, user_id, event_type, page_url,
                  product=None, quantity=0, revenue=0.0,
                  device="", source=""):
        nonlocal event_seq
        event_seq += 1
        events.append({
            "event_id": f"evt-{event_seq:06d}",
            "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "session_id": session_id,
            "user_id": user_id,
            "event_type": event_type,
            "page_url": page_url,
            "product_id": product[0] if product else "",
            "product_name": product[1] if product else "",
            "product_category": product[2] if product else "",
            "price_usd": f"{product[3]:.2f}" if product else "",
            "quantity": quantity if quantity else "",
            "revenue_usd": f"{revenue:.2f}" if revenue else "0.00",
            "device_type": device,
            "traffic_source": source,
            "country": "US",
        })

    for i in range(1, NUM_SESSIONS + 1):
        session_id = f"sess-{i:04d}"
        # Some users return for more than one session in the window.
        user_id = f"user-{rng.randint(1, 420):04d}"
        device = rng.choices(DEVICES, weights=DEVICE_WEIGHTS)[0]
        source = rng.choices(TRAFFIC_SOURCES, weights=SOURCE_WEIGHTS)[0]
        ts = WINDOW_START + timedelta(seconds=rng.randint(0, WINDOW_MINUTES * 60 - 1800))

        # Stage 1: page_view (1 to 3 landing / browse pages per session)
        for _ in range(rng.randint(1, 3)):
            add_event(ts, session_id, user_id, "page_view",
                      rng.choice(LANDING_PAGES), device=device, source=source)
            ts += timedelta(seconds=rng.randint(15, 240))

        if rng.random() >= P_PRODUCT_VIEW:
            continue

        # Stage 2: product_view (1 to 3 products viewed)
        viewed = rng.sample(PRODUCTS, k=rng.randint(1, 3))
        for product in viewed:
            add_event(ts, session_id, user_id, "product_view",
                      f"/product/{product[0].lower()}", product=product,
                      device=device, source=source)
            ts += timedelta(seconds=rng.randint(20, 300))

        if rng.random() >= P_ADD_TO_CART:
            continue

        # Stage 3: add_to_cart (one of the viewed products)
        cart_product = rng.choice(viewed)
        quantity = rng.choice([1, 1, 1, 2])
        add_event(ts, session_id, user_id, "add_to_cart", "/cart",
                  product=cart_product, quantity=quantity,
                  device=device, source=source)
        ts += timedelta(seconds=rng.randint(30, 360))

        if rng.random() >= P_CHECKOUT:
            continue

        # Stage 4: checkout
        add_event(ts, session_id, user_id, "checkout", "/checkout",
                  product=cart_product, quantity=quantity,
                  device=device, source=source)
        ts += timedelta(seconds=rng.randint(45, 420))

        if rng.random() >= P_PURCHASE:
            continue

        # Stage 5: purchase (revenue is recognised here only)
        revenue = round(cart_product[3] * quantity, 2)
        add_event(ts, session_id, user_id, "purchase", "/order/confirmation",
                  product=cart_product, quantity=quantity, revenue=revenue,
                  device=device, source=source)

    events.sort(key=lambda e: (e["event_timestamp"], e["event_id"]))
    # Re-number event_id in chronological order for a clean raw file.
    for idx, event in enumerate(events, start=1):
        event["event_id"] = f"evt-{idx:06d}"
    return events


def aggregate(events):
    """Compute funnel KPIs from the raw event list."""
    total_events = len(events)
    sessions = {e["session_id"] for e in events}
    users = {e["user_id"] for e in events}

    # Distinct sessions reaching each funnel stage.
    stage_sessions = {stage: set() for stage in FUNNEL_STAGES}
    stage_events = Counter()
    for e in events:
        stage_sessions[e["event_type"]].add(e["session_id"])
        stage_events[e["event_type"]] += 1

    funnel = []
    first_stage_sessions = len(stage_sessions[FUNNEL_STAGES[0]])
    previous = None
    for stage in FUNNEL_STAGES:
        count = len(stage_sessions[stage])
        funnel.append({
            "stage": stage,
            "sessions": count,
            "events": stage_events[stage],
            "conversion_from_start_pct": round(100.0 * count / first_stage_sessions, 2),
            "conversion_from_previous_pct": (
                100.0 if previous is None else round(100.0 * count / previous, 2)
            ),
        })
        previous = count

    purchases = [e for e in events if e["event_type"] == "purchase"]
    total_revenue = round(sum(float(e["revenue_usd"]) for e in purchases), 2)
    orders = len(purchases)
    avg_order_value = round(total_revenue / orders, 2) if orders else 0.0
    overall_conversion = round(
        100.0 * len(stage_sessions["purchase"]) / first_stage_sessions, 2
    )

    # Events per hour and per minute.
    per_hour = Counter()
    per_minute = Counter()
    for e in events:
        ts = e["event_timestamp"]  # YYYY-MM-DDTHH:MM:SSZ
        per_hour[ts[:13] + ":00Z"] += 1
        per_minute[ts[:16]] += 1
    events_per_hour = [
        {"hour_utc": hour, "events": per_hour[hour]} for hour in sorted(per_hour)
    ]
    active_minutes = len(per_minute)
    avg_events_per_minute = round(total_events / active_minutes, 2) if active_minutes else 0.0
    peak_minute, peak_minute_events = max(per_minute.items(), key=lambda kv: kv[1])

    # Top products by product_view events, with purchases and revenue.
    product_views = Counter()
    product_purchases = Counter()
    product_revenue = defaultdict(float)
    product_names = {}
    for e in events:
        if not e["product_id"]:
            continue
        product_names[e["product_id"]] = e["product_name"]
        if e["event_type"] == "product_view":
            product_views[e["product_id"]] += 1
        elif e["event_type"] == "purchase":
            product_purchases[e["product_id"]] += 1
            product_revenue[e["product_id"]] += float(e["revenue_usd"])
    top_products = [
        {
            "product_id": pid,
            "product_name": product_names[pid],
            "product_views": views,
            "purchases": product_purchases.get(pid, 0),
            "revenue_usd": round(product_revenue.get(pid, 0.0), 2),
        }
        for pid, views in product_views.most_common(5)
    ]

    top_pages = [
        {"page_url": page, "events": count}
        for page, count in Counter(e["page_url"] for e in events).most_common(5)
    ]

    by_device = dict(Counter(e["device_type"] for e in events))
    by_source = dict(Counter(e["traffic_source"] for e in events))

    return {
        "synthetic_data": True,
        "seed": SEED,
        "window_start_utc": WINDOW_START.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window_hours": WINDOW_MINUTES // 60,
        "total_events": total_events,
        "total_sessions": len(sessions),
        "active_users": len(users),
        "funnel": funnel,
        "overall_conversion_pct": overall_conversion,
        "orders": orders,
        "total_revenue_usd": total_revenue,
        "avg_order_value_usd": avg_order_value,
        "events_per_hour": events_per_hour,
        "avg_events_per_minute": avg_events_per_minute,
        "peak_minute_utc": peak_minute.replace("T", " ") + " UTC",
        "peak_minute_events": peak_minute_events,
        "top_products": top_products,
        "top_pages": top_pages,
        "events_by_device": by_device,
        "events_by_traffic_source": by_source,
    }


def write_outputs(events, kpis):
    EVENTS_CSV.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    with EVENTS_CSV.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=EVENT_FIELDS)
        writer.writeheader()
        writer.writerows(events)

    with (OUTPUT_DIR / "kpi_summary.json").open("w", encoding="utf-8") as fh:
        json.dump(kpis, fh, indent=2)
        fh.write("\n")

    with (OUTPUT_DIR / "funnel_kpis.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=[
            "stage", "sessions", "events",
            "conversion_from_start_pct", "conversion_from_previous_pct",
        ])
        writer.writeheader()
        writer.writerows(kpis["funnel"])

    with (OUTPUT_DIR / "events_per_hour.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["hour_utc", "events"])
        writer.writeheader()
        writer.writerows(kpis["events_per_hour"])

    with (OUTPUT_DIR / "top_products.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=[
            "product_id", "product_name", "product_views", "purchases", "revenue_usd",
        ])
        writer.writeheader()
        writer.writerows(kpis["top_products"])


def write_dashboard(kpis):
    """Self-contained dashboard.html built from the actual generated KPIs."""
    max_sessions = max(row["sessions"] for row in kpis["funnel"]) or 1
    funnel_rows = "\n".join(
        f'      <tr><td>{row["stage"]}</td><td>{row["sessions"]}</td>'
        f'<td>{row["events"]}</td>'
        f'<td>{row["conversion_from_previous_pct"]:.2f}%</td>'
        f'<td>{row["conversion_from_start_pct"]:.2f}%</td></tr>'
        for row in kpis["funnel"]
    )
    funnel_bars = "\n".join(
        f'      <div class="bar-row"><span class="bar-label">{row["stage"]}</span>'
        f'<div class="bar-track"><div class="bar" '
        f'style="width:{100.0 * row["sessions"] / max_sessions:.1f}%"></div></div>'
        f'<span class="bar-value">{row["sessions"]} sessions</span></div>'
        for row in kpis["funnel"]
    )
    max_hour_events = max(row["events"] for row in kpis["events_per_hour"]) or 1
    hour_bars = "\n".join(
        f'      <div class="bar-row"><span class="bar-label">{row["hour_utc"][11:16]} UTC</span>'
        f'<div class="bar-track"><div class="bar hour" '
        f'style="width:{100.0 * row["events"] / max_hour_events:.1f}%"></div></div>'
        f'<span class="bar-value">{row["events"]} events</span></div>'
        for row in kpis["events_per_hour"]
    )
    product_rows = "\n".join(
        f'      <tr><td>{row["product_id"]}</td><td>{row["product_name"]}</td>'
        f'<td>{row["product_views"]}</td><td>{row["purchases"]}</td>'
        f'<td>${row["revenue_usd"]:,.2f}</td></tr>'
        for row in kpis["top_products"]
    )
    page_rows = "\n".join(
        f'      <tr><td>{row["page_url"]}</td><td>{row["events"]}</td></tr>'
        for row in kpis["top_pages"]
    )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Realtime Clickstream Funnel Dashboard</title>
<style>
  body {{ font-family: Arial, Helvetica, sans-serif; margin: 0; background: #f4f6f8; color: #1c2733; }}
  header {{ background: #123a5f; color: #ffffff; padding: 24px 32px; }}
  header h1 {{ margin: 0 0 6px 0; font-size: 24px; }}
  header p {{ margin: 0; font-size: 14px; opacity: 0.9; }}
  main {{ max-width: 1080px; margin: 0 auto; padding: 24px 16px 40px 16px; }}
  .cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; margin-bottom: 22px; }}
  .card {{ background: #ffffff; border: 1px solid #d9e1e8; border-radius: 10px; padding: 16px; }}
  .card .label {{ font-size: 12px; text-transform: uppercase; letter-spacing: 0.05em; color: #5b6b7a; }}
  .card .value {{ font-size: 28px; font-weight: bold; margin-top: 6px; }}
  .card .note {{ font-size: 12px; color: #5b6b7a; margin-top: 4px; }}
  section {{ background: #ffffff; border: 1px solid #d9e1e8; border-radius: 10px; padding: 18px; margin-bottom: 18px; }}
  section h2 {{ margin: 0 0 14px 0; font-size: 17px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 14px; }}
  th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid #e6ecf1; }}
  th {{ color: #5b6b7a; font-size: 12px; text-transform: uppercase; letter-spacing: 0.04em; }}
  .bar-row {{ display: flex; align-items: center; gap: 10px; margin: 8px 0; font-size: 13px; }}
  .bar-label {{ width: 130px; text-align: right; color: #33475b; }}
  .bar-track {{ flex: 1; background: #e6ecf1; border-radius: 6px; height: 20px; }}
  .bar {{ height: 20px; border-radius: 6px; background: #1f7a8c; }}
  .bar.hour {{ background: #e07a2f; }}
  .bar-value {{ width: 120px; color: #33475b; }}
  footer {{ font-size: 12px; color: #5b6b7a; text-align: center; padding: 10px; }}
</style>
</head>
<body>
<header>
  <h1>Realtime Clickstream Funnel Dashboard</h1>
  <p>Synthetic data - local simulation of an Event Hub / Kafka to Spark Structured Streaming to Delta Lake pipeline. Window: {kpis["window_start_utc"]} for {kpis["window_hours"]} hours, seed {kpis["seed"]}.</p>
</header>
<main>
  <div class="cards">
    <div class="card"><div class="label">Total events</div><div class="value">{kpis["total_events"]:,}</div><div class="note">all event types</div></div>
    <div class="card"><div class="label">Sessions</div><div class="value">{kpis["total_sessions"]:,}</div><div class="note">simulated sessions</div></div>
    <div class="card"><div class="label">Active users</div><div class="value">{kpis["active_users"]:,}</div><div class="note">distinct user_id</div></div>
    <div class="card"><div class="label">Overall conversion</div><div class="value">{kpis["overall_conversion_pct"]:.2f}%</div><div class="note">purchase sessions / page_view sessions</div></div>
    <div class="card"><div class="label">Orders</div><div class="value">{kpis["orders"]:,}</div><div class="note">purchase events</div></div>
    <div class="card"><div class="label">Revenue</div><div class="value">${kpis["total_revenue_usd"]:,.2f}</div><div class="note">synthetic revenue</div></div>
    <div class="card"><div class="label">Avg order value</div><div class="value">${kpis["avg_order_value_usd"]:,.2f}</div><div class="note">revenue / orders</div></div>
    <div class="card"><div class="label">Avg events / minute</div><div class="value">{kpis["avg_events_per_minute"]:.2f}</div><div class="note">peak {kpis["peak_minute_events"]} at {kpis["peak_minute_utc"]}</div></div>
  </div>

  <section>
    <h2>Funnel - sessions by stage</h2>
{funnel_bars}
    <table>
      <tr><th>Stage</th><th>Sessions</th><th>Events</th><th>From previous</th><th>From start</th></tr>
{funnel_rows}
    </table>
  </section>

  <section>
    <h2>Events per hour (UTC)</h2>
{hour_bars}
  </section>

  <section>
    <h2>Top products by product views</h2>
    <table>
      <tr><th>Product ID</th><th>Product</th><th>Views</th><th>Purchases</th><th>Revenue</th></tr>
{product_rows}
    </table>
  </section>

  <section>
    <h2>Top pages by events</h2>
    <table>
      <tr><th>Page</th><th>Events</th></tr>
{page_rows}
    </table>
  </section>
</main>
<footer>Synthetic data generated locally by src/simulate_and_aggregate.py - no real customer data. Plain local simulation of the streaming design in README.md.</footer>
</body>
</html>
"""
    DASHBOARD_HTML.write_text(html, encoding="utf-8")


def print_summary(kpis):
    print("=" * 64)
    print("Realtime clickstream pipeline - local simulation (synthetic data)")
    print("=" * 64)
    print(f"Window (UTC)        : {kpis['window_start_utc']} for {kpis['window_hours']} hours")
    print(f"Seed                : {kpis['seed']}")
    print(f"Total events        : {kpis['total_events']}")
    print(f"Total sessions      : {kpis['total_sessions']}")
    print(f"Active users        : {kpis['active_users']}")
    print()
    print("Funnel (distinct sessions per stage):")
    for row in kpis["funnel"]:
        print(
            f"  {row['stage']:<14} sessions={row['sessions']:>4}  "
            f"events={row['events']:>4}  "
            f"from_previous={row['conversion_from_previous_pct']:>6.2f}%  "
            f"from_start={row['conversion_from_start_pct']:>6.2f}%"
        )
    print()
    print(f"Overall conversion  : {kpis['overall_conversion_pct']:.2f}%")
    print(f"Orders              : {kpis['orders']}")
    print(f"Total revenue (USD) : {kpis['total_revenue_usd']:.2f}")
    print(f"Avg order value     : {kpis['avg_order_value_usd']:.2f}")
    print(f"Avg events/minute   : {kpis['avg_events_per_minute']:.2f}")
    print(f"Peak minute         : {kpis['peak_minute_utc']} with {kpis['peak_minute_events']} events")
    print()
    print("Events per hour (UTC):")
    for row in kpis["events_per_hour"]:
        print(f"  {row['hour_utc']}  {row['events']} events")
    print()
    print("Top products by product views:")
    for row in kpis["top_products"]:
        print(
            f"  {row['product_id']}  {row['product_name']}  "
            f"views={row['product_views']}  purchases={row['purchases']}  "
            f"revenue={row['revenue_usd']:.2f}"
        )
    print()
    print("Top pages by events:")
    for row in kpis["top_pages"]:
        print(f"  {row['page_url']}  {row['events']} events")
    print()
    print(f"Wrote {EVENTS_CSV.relative_to(PROJECT_ROOT)}")
    print(f"Wrote output/kpi_summary.json, output/funnel_kpis.csv, "
          f"output/events_per_hour.csv, output/top_products.csv")
    print(f"Wrote dashboard.html")


def main():
    rng = random.Random(SEED)
    events = simulate_events(rng)
    kpis = aggregate(events)
    write_outputs(events, kpis)
    write_dashboard(kpis)
    print_summary(kpis)


if __name__ == "__main__":
    main()
