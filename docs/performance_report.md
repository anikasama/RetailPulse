\# RetailPulse — Performance and Validation Report



\## 1. Environment



The project was developed and validated in a local Windows environment.



| Component | Environment |

|---|---|

| Operating system | Windows 11 |

| Python | 3.13.9 |

| Java | 17 |

| Apache Spark | 4.0.3 |

| PostgreSQL | 16.16 |

| Redpanda | v25.2.9 |

| Streamlit | 1.67.0 |

| Docker | Docker Desktop with WSL2 |

| System memory | Approximately 8 GB |



\## 2. Source Dataset Volume



The nine source CSV tables contain 1,550,922 rows in total.



\## 3. Batch Processing Results



| Dataset | Processed records |

|---|---:|

| Customers | 99,441 |

| Geolocation | 1,000,163 |

| Orders | 99,441 |

| Order items | 112,650 |

| Order payments | 103,886 |

| Order reviews | 98,410 |

| Products | 32,951 |

| Sellers | 3,095 |

| Category translations | 71 |



\## 4. Gold Warehouse Results



| Table | Rows |

|---|---:|

| Batch dimension customers | 99,441 |

| Batch dimension products | 32,951 |

| Batch dimension sellers | 3,095 |

| Batch dimension date | 634 |

| Batch fact orders | 99,441 |

| Batch fact order items | 112,650 |



The total number of rows across these six tables is 347,212.



This total counts rows across different tables; it is not a count of unique business entities.



\## 5. Data Quality



The verified batch pipeline reported:



\- 16 critical data-quality checks.

\- Zero failures across those critical checks.

\- Overall batch quality status: PASSED.



The checks include key uniqueness, missing keys, referential integrity, invalid measures, and delivery-duration validation.



\## 6. Automated Testing



The latest recorded test run:



```text

48 passed in 3.06s

```



The test suite covers ingestion, transformations, data quality, processing, database operations, and streaming-related components.



\## 7. Dashboard Metrics



The batch dashboard displayed:



\- 99,441 orders.

\- 112,650 order items.

\- Total payments of approximately ₹16,008,872.12.

\- Average payment of approximately ₹160.99.

\- Average review score of approximately 4.09/5.

\- Average delivery duration of approximately 12.50 days.



These are project-run results, not external benchmarks.



\## 8. Streaming Validation



The streaming workflow was tested with historical order-event replay through Redpanda and Spark Structured Streaming.



The dashboard's streaming section reflects a limited simulated event set and should not be compared directly with the full batch warehouse.



The streaming process is not a production live-event benchmark.



\## 9. Performance Limitations



No formal throughput, latency, scalability, or cloud cost benchmark has been established.



The local development machine has approximately 8 GB of RAM, so resource-intensive Spark runs can compete with Docker and other applications.



The project uses local Spark execution rather than a distributed production cluster.



\## 10. Future Benchmarking



Future performance work should measure:



\- CSV ingestion throughput.

\- Bronze-to-Silver processing duration.

\- Silver-to-Gold processing duration.

\- Event production rate.

\- Streaming processing latency.

\- PostgreSQL query response time.

\- Dashboard query response time.

\- Memory and CPU consumption.



Benchmarks should record the dataset size, hardware, configuration, and measurement method so results are reproducible.

