\# RetailPulse — Data Dictionary



\## 1. Source Dataset



RetailPulse uses nine CSV tables from the Brazilian Olist e-commerce dataset.



| Source file | Purpose |

|---|---|

| `olist\_customers\_dataset.csv` | Customer information |

| `olist\_geolocation\_dataset.csv` | Geographic information |

| `olist\_order\_items\_dataset.csv` | Products associated with orders |

| `olist\_order\_payments\_dataset.csv` | Order payment details |

| `olist\_order\_reviews\_dataset.csv` | Customer reviews |

| `olist\_orders\_dataset.csv` | Order information and timestamps |

| `olist\_products\_dataset.csv` | Product attributes |

| `olist\_sellers\_dataset.csv` | Seller information |

| `product\_category\_name\_translation.csv` | Product category translations |



\## 2. Bronze Layer



The Bronze layer contains ingested Parquet versions of the source datasets.



Ingestion metadata includes:



| Column | Meaning |

|---|---|

| `\_ingested\_at` | Time the record was ingested |

| `\_source\_file` | Original source filename |

| `\_batch\_id` | Ingestion batch identifier |



\## 3. Silver Layer



The batch Silver layer contains cleaned and standardized versions of the nine source tables.



Important processing operations:

\- Duplicate handling.

\- Type conversion.

\- Standardization.

\- Timestamp processing.

\- Key validation.



The streaming Silver layer contains validated event records, alongside quarantined invalid records and a quality report.



\## 4. Gold Batch Warehouse



\### Dimension tables



| Table | Purpose |

|---|---|

| `dim\_customers` | Customer attributes |

| `dim\_products` | Product and category attributes |

| `dim\_sellers` | Seller attributes |

| `dim\_date` | Calendar attributes |



\### Fact tables



| Table | Purpose |

|---|---|

| `fact\_orders` | Order-level analytical records |

| `fact\_order\_items` | Order-item-level analytical records |



The PostgreSQL batch equivalents use the `batch\_` prefix.



\### Important fact measures



\- Order payment summary.

\- Review summary.

\- Delivery duration.

\- Item price.

\- Freight value.

\- Item total value.



\## 5. Streaming Gold Outputs



| Output | Purpose |

|---|---|

| `gold\_orders.parquet` | Processed event-level order records |

| `orders\_by\_status.parquet` | Order counts by status |

| `daily\_order\_trends.parquet` | Daily event/order trends |

| `delivery\_performance.parquet` | Delivery performance distribution |

| `business\_metrics.json` | Aggregated business metrics |



These outputs are loaded into separate streaming analytics tables in PostgreSQL.



\## 6. Data Quality Rules



The batch pipeline checks:

\- Duplicate business keys.

\- Duplicate dimension keys.

\- Missing primary keys.

\- Invalid review scores.

\- Invalid item prices and freight.

\- Invalid payment values.

\- Negative delivery durations.

\- Foreign-key relationships between facts and dimensions.



The streaming Silver process checks required fields and valid order statuses, and quarantines invalid records.



\## 7. Data Interpretation Notes



\- Geolocation data can contain multiple records for a ZIP prefix; ZIP prefix alone is not a safe unique key.

\- Missing timestamps may be legitimate for certain order statuses.

\- Review and product attributes can contain optional null values.

\- Source column spellings such as `product\_name\_lenght` are retained where appropriate.

\- Streaming data represents simulated historical event replay, not live production traffic.

