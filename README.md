# E-Commerce Analytics Data Pipeline | dbt & Databricks

A SQL-based analytics pipeline for an e-commerce dataset containing customers, orders, order items, and products. The repository uses **dbt Core** to define transformations and tests, **Databricks** to store and query the resulting tables, and **GitHub** to version the project. The models follow a Bronze/Silver/Gold layout and produce separate order-level and order-item-level facts for reporting.

This is a portfolio/reference implementation using CSV input files. The repository contains deployment configuration, but the presence of that configuration does **not** establish that a live deployment, scheduled job, dashboard, or CI/CD run has succeeded.

## 1. Problem statement

An e-commerce business needs consistent answers to questions such as:

- How many orders were placed, and what was the reported order revenue?
- What is the average order value over a given period?
- Which products and categories account for the most item-level sales?
- How do orders relate to customers, and how can changes to customer attributes be tracked?

The raw data is spread across four related datasets. Querying them directly requires repeated joins, data-type handling, and care around **grain**: one order can have many order items. Joining an order total onto every item and then summing the total would count the same order more than once.

The pipeline separates those concerns into staging models, intermediate transformations, and reporting-oriented fact and dimension tables.

## 2. Architecture

The project uses **Databricks schemas** named `bronze`, `silver`, and `gold`. dbt creates the tables and views; the SQL executes in Databricks rather than moving the data into a separate dbt database.

```mermaid
flowchart TB
    subgraph INPUT["Input CSV files"]
        C["Customers"]
        O["Orders"]
        I["Order items"]
        P["Products"]
    end

    subgraph BRONZE["Bronze · dbt seeds"]
        RC["raw_customers"]
        RO["raw_orders"]
        RI["raw_order_items"]
        RP["raw_products"]
    end

    subgraph SILVER["Silver · dbt views"]
        SO["stg_orders"]
        SI["stg_order_items"]
        SP["stg_products"]
        IO["int_orders_enriched"]
        II["int_order_items_with_product"]
    end

    subgraph GOLD["Gold · reporting models"]
        SC["scd_customers · snapshot"]
        FO["fct_orders · incremental"]
        FI["fct_order_items · incremental"]
        DP["dim_products · table"]
    end

    C --> RC
    O --> RO
    I --> RI
    P --> RP
    RO --> SO
    RI --> SI
    RP --> SP
    RC -->|"dbt snapshot"| SC
    SO --> IO
    SI --> IO
    SC -->|"current customer version"| IO
    SO --> II
    SI --> II
    SP --> II
    IO --> FO
    II --> FI
    SP --> DP
```

The customer path differs from the others: **there is no `stg_customers` model** in this repository. The `scd_customers` snapshot reads `raw_customers` directly and is created in Gold.

The repository also includes a [conceptual dimensional-model diagram](docs/star_schema.png). For exact column names and SCD validity fields, the SQL models are authoritative.

### Layer responsibilities

| Layer | Objects in this repository | Purpose |
| --- | --- | --- |
| **Bronze** | `raw_customers`, `raw_orders`, `raw_order_items`, `raw_products` | Load sample CSV data into Databricks with declared column types. |
| **Silver — staging** | `stg_orders`, `stg_order_items`, `stg_products` | Apply basic casting, naming, and string standardization. |
| **Silver — intermediate** | `int_orders_enriched`, `int_order_items_with_product` | Join related entities and calculate reusable order and line-level fields. |
| **Gold** | `fct_orders`, `fct_order_items`, `dim_products`, `scd_customers` | Provide reporting grains, product attributes, and customer history. |

## 3. Source data and relationships

Four CSV files in [`seeds/`](seeds/) supply the example data:

| File | Business key | Main fields |
| --- | --- | --- |
| `raw_customers.csv` | `customer_id` | Name, email, country, creation timestamp |
| `raw_orders.csv` | `order_id` | Customer, order date, status, total amount |
| `raw_order_items.csv` | `order_item_id` | Order, product, quantity, unit price |
| `raw_products.csv` | `product_id` | Product name, category, current price |

A customer can place multiple orders; an order can contain multiple items; and many items can reference the same product. The models use these keys to assemble the reporting tables.

**Important:** These inputs are **dbt seeds**, not a connector to a live commerce platform. `dbt seed` loads the CSV files into Bronze. The source files are managed within the repository.

## 4. How the transformations work

### Stage 1 — Load raw records

`dbt_project.yml` assigns the four seeds to `bronze` and declares column types, including dates, timestamps, quantities, and amounts. This establishes the source tables used by later models.

### Stage 2 — Standardize source fields

The staging models are materialized as **views**:

- `stg_orders` casts dates and amounts and applies `lower(trim(status))` to order statuses.
- `stg_order_items` casts `quantity` to an integer and `unit_price` to `decimal(12,2)`.
- `stg_products` trims product names/categories and casts the current price to `decimal(12,2)`.

They use `ref()` to depend on the seeded tables. dbt uses those references to determine model dependencies and build order.

### Stage 3 — Prepare reusable business logic

`int_orders_enriched` brings orders together with their current customer attributes and aggregates the order-item records to calculate:

- `line_count` — number of line-item records in an order;
- `total_quantity` — sum of item quantities;
- `line_total_amount` — sum of `quantity * unit_price` across the order's items.

`int_order_items_with_product` keeps **one row per order item** and adds product information, customer/order context, and a calculated `line_total`.

Both intermediate models are views in `silver`.

### Stage 4 — Build the reporting models

| Model | Grain | Materialization | Used for |
| --- | --- | --- | --- |
| `fct_orders` | One row per `order_id` | Incremental | Order counts, reported order revenue, average order value |
| `fct_order_items` | One row per `order_item_id` | Incremental | Units, item-level revenue, product/category sales |
| `dim_products` | One row per `product_id` | Table | Product name, category, current listed price |
| `scd_customers` | One row per **customer version**, not necessarily one per customer | dbt snapshot | Customer attributes and change history |

**Why use two facts?** Suppose an order contains three items. `fct_orders` has one row for that order; `fct_order_items` has three. A query that joins them and sums `fct_orders.revenue` will repeat the order amount three times. Order-wide metrics should come from `fct_orders`. Product/category metrics should come from `fct_order_items` using its own `revenue` field, derived from item quantity and unit price.

There is another distinction: `fct_orders.revenue` comes from `raw_orders.total_amount`, while `fct_order_items.revenue` is calculated as `quantity * unit_price`. Any reconciliation should explicitly account for the source data's business rules rather than assume these measures are always identical.

### Stage 5 — Track customer changes

The `scd_customers` snapshot uses dbt's **check strategy** with `customer_id` as the business key. Changes to `first_name`, `last_name`, `email`, or `country` create a new version of a customer record. dbt's `dbt_valid_from` and `dbt_valid_to` columns identify when each version was valid; `dbt_valid_to IS NULL` identifies the current version.

`int_orders_enriched` intentionally joins the **current** customer version. That supports current-attribute reporting, but it is **not** a historical point-in-time customer join for every order.

### Stage 6 — Incremental fact tables

Both fact models use `materialized='incremental'`, a unique key, and `merge_update_columns` configuration:

- `fct_orders`: unique key `order_id`;
- `fct_order_items`: unique key `order_item_id`.

On incremental runs, both models filter upstream records to `order_date > MAX(order_date)` already stored in their target table. This is the **implemented logic**, not a general-purpose change-data-capture solution. Late-arriving records with an older date, or changes to existing records on the same date, may be skipped. A watermark/lookback strategy would be an improvement for a continuously updated source.

## 5. Data quality checks

The repository defines two types of dbt tests:

| Type | Examples |
| --- | --- |
| **Generic tests in YAML** | `unique` and `not_null` on keys; `relationships` between orders, items, products, and customers; `accepted_values` for order status. |
| **Singular SQL tests** | No negative fact-order revenue; no future order dates; positive item quantities; positive product prices; valid-looking customer email addresses. |

A singular test fails when its SQL query returns one or more rows. The presence of these tests in the repository does **not** by itself confirm that a run passed.

Descriptions for staging, intermediate, mart, and snapshot models are kept in YAML files. [`models/marts/core/_exposures.yml`](models/marts/core/_exposures.yml) declares intended downstream consumers; the example dashboard and notebook URLs there should not be treated as proof that those assets exist.

## 6. Repository structure

```text
.
├── .github/workflows/
│   ├── deploy-bundle-dev.yml       # deploy bundle on pushes to dev
│   └── deploy-bundle-prod.yml      # deploy bundle on pushes to main
├── databricks.yml                  # bundle targets and variables
├── resources/
│   └── dbt_shopflow_job.yml       # Databricks job definition
├── dbt_project.yml                 # dbt paths, schemas, materializations
├── profiles.yml.example            # connection template
├── requirements.txt                # dbt Core and Databricks adapter
├── packages.yml                    # dbt_utils dependency
├── seeds/                          # four raw CSV inputs
├── models/
│   ├── staging/                    # stg_*.sql and tests
│   ├── intermediate/               # int_*.sql
│   └── marts/core/                 # facts, product dimension, exposures
├── snapshots/                      # scd_customers snapshot
├── tests/                          # singular SQL tests
├── macros/
│   └── generate_schema_name.sql    # use custom schema names directly
├── docs/
│   ├── star_schema.png
│   └── analysis_notebook.ipynb
├── COMMIT_HISTORY_NOTE.md          # commit-history provenance
└── LICENSE
```

The custom `generate_schema_name` macro uses configured schema names (`bronze`, `silver`, `gold`) directly rather than adding dbt's usual target-schema prefix. That is convenient for this isolated project, but shared environments should use separate catalogs/schemas or another isolation strategy to prevent developers from writing to the same objects.

## 7. Run locally with dbt Core

### Prerequisites

- Python and a virtual environment compatible with the versions in [`requirements.txt`](requirements.txt).
- A Databricks workspace with access to a **SQL Warehouse**.
- Permission to create/read the relevant catalog and schemas (the example configuration uses catalog `workspace`).
- Workspace hostname, SQL Warehouse HTTP path, and a supported authentication method.

### Step 1 — Clone and install

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd <YOUR_REPOSITORY_DIRECTORY>
python -m venv .venv
source .venv/bin/activate             # macOS/Linux
# On Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Step 2 — Configure the Databricks connection

Create a local `profiles.yml` in the project root. The checked-in [`profiles.yml.example`](profiles.yml.example) shows the expected profile structure; replace its example host and credentials. For local development, the following version reads connection values from environment variables rather than storing a token in Git:

```yaml
shopflow_analytics:
  target: dev
  outputs:
    dev:
      type: databricks
      host: "{{ env_var('DBT_DATABRICKS_HOST') }}"
      http_path: "{{ env_var('DATABRICKS_HTTP_PATH') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      catalog: workspace
      schema: silver
      threads: 4
```

Set the values in your shell (examples below use Bash):

```bash
export DBT_DATABRICKS_HOST="<workspace-hostname-without-https>"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/<warehouse-id>"
export DATABRICKS_TOKEN="<your-token>"
export DBT_PROFILES_DIR="$PWD"
```

Use your own Databricks hostname, warehouse, and catalog. The local `profiles.yml` is already excluded by `.gitignore`. Do not commit credentials, `.env` files, or access tokens.

### Step 3 — Check connectivity and build in dependency order

```bash
dbt deps
dbt debug
dbt seed
dbt snapshot
dbt run
dbt test
```

The order matters: the `scd_customers` snapshot must exist before `int_orders_enriched` can reference it. For a fresh installation, seed the raw CSV files first, create the snapshot, then run the SQL models and tests.

To generate and inspect the dbt documentation locally:

```bash
dbt docs generate
dbt docs serve
```

### Step 4 — Explore the Gold tables

The examples below use the sample catalog and schemas from this project. Adjust the catalog if you configured another one.

**Orders and average order value by day**

```sql
SELECT
    order_date,
    COUNT(*) AS order_count,
    SUM(revenue) AS reported_order_revenue,
    AVG(revenue) AS average_order_value
FROM workspace.gold.fct_orders
WHERE status = 'delivered'
GROUP BY order_date
ORDER BY order_date;
```

**Item revenue by product category**

```sql
SELECT
    product_category,
    SUM(quantity) AS units_sold,
    SUM(revenue) AS item_revenue
FROM workspace.gold.fct_order_items
WHERE order_status = 'delivered'
GROUP BY product_category
ORDER BY item_revenue DESC;
```

These queries use `delivered` as an example reporting filter. A real business needs an agreed definition of revenue, especially for cancelled/returned orders and payments.

## 8. Deploy with Databricks bundles

The repository contains **Databricks Asset Bundle** configuration (now also referred to as *Declarative Automation Bundles*). This is a deployable **definition**, not evidence that it was deployed or run.

- [`databricks.yml`](databricks.yml) defines `dev` and `prod` targets and warehouse/catalog variables.
- [`resources/dbt_shopflow_job.yml`](resources/dbt_shopflow_job.yml) defines job resource **`shopflow_dbt_job`** with a dbt task running `dbt deps`, `dbt seed`, `dbt snapshot`, `dbt run`, and `dbt test`.
- The job uses the configured Databricks SQL Warehouse and the `dbt-databricks` environment dependency.

### Before deploying

1. Install and authenticate the **Databricks CLI** for a workspace where you have job and schema permissions.
2. Replace the example/default SQL Warehouse IDs in `databricks.yml` with IDs from **your** workspace. Review the catalog (`workspace`) and workspace paths as well.
3. Verify that the specified dbt job environment and Databricks features are supported in your workspace.
4. Validate in `dev` before attempting `prod`.

From the repository root:

```bash
# Example: authenticate interactively with Databricks CLI
databricks auth login --host "https://<your-workspace-hostname>"

databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev shopflow_dbt_job
```

**Deploying** creates or updates the job definition in Databricks. **Running** executes the job. These are separate actions. Check the Databricks job-run logs and the target schemas to confirm that the run succeeds.

After reviewing the production target, the corresponding commands are:

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run -t prod shopflow_dbt_job
```

Do not run the production commands until the target, permissions, data destination, and credentials are correct.

### GitHub Actions deployment configuration

Two workflows are included:

| Workflow | Trigger | Action configured |
| --- | --- | --- |
| `.github/workflows/deploy-bundle-dev.yml` | Push to `dev` | Validate and deploy the `dev` bundle |
| `.github/workflows/deploy-bundle-prod.yml` | Push to `main` | Validate and deploy the `prod` bundle |

They refer to `DATABRICKS_HOST` and `DATABRICKS_TOKEN` GitHub secrets and to the GitHub environments `dev` and `prod`. Review or disable these workflows **before your first push**, particularly the production workflow triggered by `main`. A repository push may start a deployment attempt if Actions is enabled and credentials are available.

The workflows **deploy bundle resources only**. They do **not** call `databricks bundle run`, schedule the job, or establish that dbt tests have passed. No pull-request CI test workflow is included.

## 9. Scope and limitations

The following points matter when interpreting the repository:

- **Input is sample data.** CSV seed files simulate upstream records; there is no implemented live ingestion from an API, transactional database, or object-store feed.
- **Incremental filtering is date-based.** The current `>` watermark can miss updates and late-arriving records whose `order_date` is not newer than the target's maximum date.
- **Customer enrichment uses current attributes.** The snapshot preserves versions, but the order-enrichment model is not an as-of historical join.
- **Exposures describe intended consumers.** Example dashboard URLs and notebook references do not prove that dashboards or AI/BI tools were built.
- **Deployment is configuration, not execution evidence.** Bundle YAML and GitHub Actions files are present, but deployment, job execution, and test outcomes require separate verification.
- **Separate grains need separate calculations.** Do not sum order-level revenue after joining it to all order-item rows.

A useful next step would be to test a second load containing a changed customer record and a late-arriving order, then document the observed snapshot and incremental-model behavior.

## 10. References and provenance

- [dbt Databricks connection documentation](https://docs.getdbt.com/docs/local/connect-data-platform/databricks-setup)
- [dbt `env_var` documentation](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var)
- [Databricks bundle documentation](https://docs.databricks.com/aws/en/dev-tools/bundles)
- [GitHub Mermaid diagram support](https://docs.github.com/en/get-started/writing-on-github/working-with-advanced-formatting/creating-diagrams)
- [Reconstructed commit history disclosure](COMMIT_HISTORY_NOTE.md)

The existing [`LICENSE`](LICENSE) file retains attribution to the source repository's copyright holder. The reconstructed commits are not a record of the original development dates; see `COMMIT_HISTORY_NOTE.md` for the distinction.
