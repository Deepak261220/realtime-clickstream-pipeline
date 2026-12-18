# Realtime Clickstream Pipeline

A realtime e-commerce clickstream pipeline design with a runnable local
simulation. The production design streams events from a web or mobile
app through Azure Event Hubs (or Kafka) into Spark Structured Streaming
on Azure Databricks, lands them in Delta Lake Bronze, Silver and Gold
tables, and serves funnel KPIs to a dashboard. The local implementation
in this repo simulates the same event flow and KPI logic in pure Python
so the whole pipeline can be run and verified on a laptop with no cloud
account and no extra packages.

All data in this repo is synthetic. It is generated locally with a fixed
seed for portfolio demonstration only. No real customer data is used.

## Architecture design

```text
Web / mobile app
      |
      |  JSON events (page_view, product_view, add_to_cart,
      |               checkout, purchase)
      v
Azure Event Hubs (Kafka protocol, port 9093)  - or Apache Kafka
      |
      v
Spark Structured Streaming (Azure Databricks)
  - parse JSON with an explicit schema
  - watermark on event_timestamp (15 minutes) for late events
  - dropDuplicatesWithinWatermark on event_id
  - 1 minute micro-batch trigger, checkpointed for exactly-once output
      |
      +--> Delta Bronze: raw parsed events, append only,
      |    with ingestion timestamp, Kafka partition and offset
      |
      +--> Delta Silver: cleaned events, valid event types only,
      |    deduplicated, partitioned by event_date
      |
      +--> Delta Gold: hourly funnel KPIs and top-product KPIs
           (windowed aggregations, update output mode)
      |
      v
Power BI / dashboard - funnel conversion, active users,
events per minute and per hour, top products and pages
```

Design choices worth noting:

- Event Hubs is used through its Kafka endpoint, so the same Spark job
  works against Event Hubs or a plain Kafka cluster by changing the
  bootstrap servers and SASL settings.
- Bronze keeps the raw event plus ingestion metadata so any Silver or
  Gold bug can be fixed by replaying from Bronze instead of asking
  producers to resend.
- The watermark bounds state for deduplication and windowed
  aggregations, so the streaming job does not keep state forever.
- Checkpoints per output table give exactly-once writes to Delta even
  if the job restarts mid-batch.
- Secrets come from a Databricks secret scope. No connection strings
  or keys are hard-coded or committed.

The Databricks version of the job is in
`notebooks/streaming_pipeline_databricks.py`. It is a design artifact
for the cloud deployment and is syntax-checked locally with
`py_compile`; it is not executed locally because it needs a Databricks
workspace, an Event Hub and Delta Lake storage.

## Local simulation implementation

`src/simulate_and_aggregate.py` is the local stand-in for the streaming
job. It uses only the Python standard library and a fixed seed (42), so
every run produces identical data and identical KPIs.

It does four things:

1. Simulates 500 e-commerce sessions over a fixed 6-hour window
   (2026-12-18 08:00 to 14:00 UTC). Each session walks the funnel
   page_view, product_view, add_to_cart, checkout, purchase with
   drop-off probabilities at each stage, a device type, a traffic
   source, and product, price and quantity details where relevant.
2. Writes the raw events to `data/sample/clickstream_events.csv`
   (synthetic data, kept in the repo as the sample input).
3. Aggregates the funnel KPIs and writes them to `output/`:
   `kpi_summary.json`, `funnel_kpis.csv`, `events_per_hour.csv` and
   `top_products.csv`.
4. Regenerates `dashboard.html`, a self-contained funnel dashboard
   built from the actual generated KPIs, and prints a KPI summary.

The same KPI logic is expressed in SQL in `sql/gold_kpis.sql` for the
Gold layer, and in Spark in the Databricks notebook, so the three
versions can be cross-checked against each other.

## Event schema

One row per event in `data/sample/clickstream_events.csv`:

| Column | Type | Description |
| --- | --- | --- |
| event_id | string | Unique event identifier, evt-000001 style |
| event_timestamp | timestamp (UTC) | When the event happened, ISO 8601 |
| session_id | string | Browsing session the event belongs to |
| user_id | string | User the session belongs to |
| event_type | string | page_view, product_view, add_to_cart, checkout or purchase |
| page_url | string | Page where the event happened |
| product_id | string | Product involved, empty for plain page views |
| product_name | string | Product display name |
| product_category | string | Electronics, Footwear, Outdoors, Home, Apparel or Fitness |
| price_usd | decimal | Unit price of the product |
| quantity | integer | Quantity in cart or order |
| revenue_usd | decimal | Recognised only on purchase events, otherwise 0.00 |
| device_type | string | mobile, desktop or tablet |
| traffic_source | string | organic_search, paid_search, social, email or direct |
| country | string | Country code, US in the sample |

## KPIs

- Funnel conversion by stage: distinct sessions reaching each stage,
  conversion from the previous stage and from the start of the funnel.
- Overall conversion: purchase sessions divided by page_view sessions.
- Active users: distinct user_id values in the window.
- Events per minute and per hour: traffic volume, average and peak
  minute, for stream sizing and trend monitoring.
- Orders, total revenue and average order value from purchase events.
- Top products by product views, with purchases and revenue.
- Top pages by event count.

## How to run

Requires Python 3.9 or newer. No packages to install.

```bash
cd realtime-clickstream-pipeline
python3 src/simulate_and_aggregate.py
```

Then open `dashboard.html` in a browser to see the funnel dashboard.
Outputs land in `output/` and the sample events in
`data/sample/clickstream_events.csv`.

## Verified results

Verified by running `python3 src/simulate_and_aggregate.py` locally.
Because the seed is fixed, re-running reproduces these numbers exactly.

- Window: 2026-12-18T08:00:00Z for 6 hours, seed 42
- Total events: 2,066
- Total sessions: 500
- Active users: 290
- Overall conversion: 16.40%
- Orders: 82
- Total revenue: $9,643.77 (synthetic)
- Average order value: $117.61
- Average events per minute: 6.04
- Peak minute: 2026-12-18 10:54 UTC with 14 events

Funnel, distinct sessions per stage:

| Stage | Sessions | Events | From previous | From start |
| --- | ---: | ---: | ---: | ---: |
| page_view | 500 | 983 | 100.00% | 100.00% |
| product_view | 366 | 731 | 73.20% | 73.20% |
| add_to_cart | 167 | 167 | 45.63% | 33.40% |
| checkout | 103 | 103 | 61.68% | 20.60% |
| purchase | 82 | 82 | 79.61% | 16.40% |

Events per hour (UTC): 08:00 - 386, 09:00 - 321, 10:00 - 396,
11:00 - 341, 12:00 - 380, 13:00 - 242.

Top products by product views:

| Product | Views | Purchases | Revenue |
| --- | ---: | ---: | ---: |
| P003 - 4K USB-C Monitor | 74 | 8 | $2,799.92 |
| P009 - Organic Cotton Hoodie | 65 | 10 | $1,024.00 |
| P011 - Bluetooth Speaker | 63 | 6 | $559.93 |
| P012 - Yoga Mat Pro | 62 | 3 | $119.85 |
| P010 - Slim-Fit Denim Jeans | 61 | 7 | $468.00 |

Top pages by events: /cart - 167, /category/outdoors - 153,
/category/apparel - 151, /search - 143, / - 141.

## Project layout

```text
realtime-clickstream-pipeline/
  README.md
  dashboard.html                  self-contained funnel dashboard
  src/
    simulate_and_aggregate.py     local simulation and KPI aggregation
  notebooks/
    streaming_pipeline_databricks.py  Spark Structured Streaming design
  sql/
    gold_kpis.sql                 Gold layer funnel KPI queries
  data/
    sample/
      clickstream_events.csv      synthetic sample events (generated)
  output/
    kpi_summary.json              all KPIs from the latest run
    funnel_kpis.csv               funnel conversion by stage
    events_per_hour.csv           traffic volume by hour
    top_products.csv              top products by views
```

## Notes and next steps

- The local simulation is batch-shaped on purpose: it proves the event
  model and KPI math deterministically. The streaming concerns
  (watermarks, checkpoints, late data, exactly-once) live in the
  Databricks notebook design.
- Natural extensions: sessionisation with gap detection, bot filtering
  in Silver, schema registry for event evolution, and alerting on
  conversion drops in Gold.
