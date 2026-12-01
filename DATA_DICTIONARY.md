# DATANEXUS Data Dictionary

## 1. Sample Source Datasets (`data/raw_samples/`)

### `customers.csv` (500 rows)
| Column | Type | Description |
| :--- | :--- | :--- |
| `customer_id` | string | Primary identifier (`CUST-1001`..`CUST-1500`) |
| `customer_name` | string | Synthetic company name |
| `email` | string | Synthetic company email |
| `region` | string | Geographic region (`apac-jp`, `apac-sg`, `us-east`, `eu-central`) |
| `segment` | string | Account tier (`Enterprise`, `Mid-Market`, `Growth`, `Startup`) |
| `signup_date` | date | Account onboarding date (`YYYY-MM-DD`) |

### `products.json` (120 rows)
| Column | Type | Description |
| :--- | :--- | :--- |
| `product_id` | string | Primary identifier (`PROD-201`..`PROD-320`) |
| `product_name` | string | Hardware/SaaS SKU name |
| `category` | string | Product category (`Cloud Hardware`, `Industrial IoT`, `Analytics SaaS`, `Networking`, `Storage Systems`) |
| `list_price` | float | Unit catalog price in USD |
| `supplier_tier` | string | `Tier-1` or `Tier-2` |

### `orders_batch.csv` (5,000 rows, ~1.7% intentional quality defects) & `orders_incremental_v2.json` (750 rows)
| Column | Type | Description |
| :--- | :--- | :--- |
| `order_id` | string | Unique order identifier |
| `customer_id` | string | Foreign key to `customers.customer_id` |
| `product_id` | string | Foreign key to `products.product_id` |
| `quantity` | int | Ordered units (`>= 1` required in validation) |
| `unit_price` | float | Unit price (`>= 0.01` required in validation) |
| `currency` | string | Currency code (normalized to uppercase in Silver) |
| `status` | string | Order status (`completed`, `shipped`, `pending`, `cancelled`) |
| `order_timestamp` | ISO-8601 | Event timestamp used as incremental watermark |
| `sales_channel` | string | Additive schema evolution column introduced in `orders_incremental_v2.json` |

## 2. Silver & Gold Lakehouse Tables

- **`silver.orders_clean`** (`silver_orders_clean`): Deduplicated orders partitioned by `order_date`, with computed `total_amount = round(quantity * unit_price, 2)` and normalized `status`/`currency`.
- **`gold.customer_revenue_mart`** (`gold_customer_revenue_mart`): Customer-level revenue aggregation partitioned by `region` with `total_orders`, `total_units`, `total_revenue`, `avg_order_value`, `first_order_date`, `last_order_date`, and `regional_revenue_rank` (PySpark `dense_rank`).
- **`gold.category_performance_mart`** (`gold_category_performance_mart`): Category-by-region summary (`order_count`, `unique_customers`, `units_sold`, `gross_revenue`, `avg_ticket_size`).
- **`bronze.telemetry_stream`** & **`silver.telemetry_windowed`**: Streaming telemetry events and 1-minute event-time windowed aggregations by `(event_window_minute, region, event_type)`.
