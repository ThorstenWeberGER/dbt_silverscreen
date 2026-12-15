![Silverscreen: a tested dbt and Snowflake pipeline that finds out why the movie theatre company is losing money, from five CSV files through staging, integration and mart layers. The right side shows the real Tableau chart of profit margin overall and by cinema, where only cinema 3 was profitable in FY24-25](docs/hero-banner.png)

# Analytics Engineering: ETL Pipeline with dbt, GitHub and Snowflake

> **For Recruiters:** An end-to-end dbt and Snowflake ETL pipeline on a medallion architecture, with automated testing. It feeds a Tableau dashboard that surfaced a real business problem hiding in messy raw data.

Over the 12 months analysed, the movie theatre company operated at an overall loss, driven mainly by two major locations. This curriculum project set out to answer one business question: why is our movie theatre company losing money?

I designed, built and tested a full, production-ready ETL pipeline with dbt (data build tool) and Snowflake. It turns a complex, messy dataset into a single source of truth. It delivers KPIs that assess the financial performance of movies across all locations, and a Tableau dashboard shows the results.

## Business impact and insights

The resulting data mart (mrt_movies_performance_incl_kpis) immediately exposed a real business problem:

| Insight | Visualization |
| --- | ---: |
| The company is operating at an overall loss over the analysed 12 months, driven primarily by two major locations. | <a href="images/analysis_1.png"><img src="images/analysis_1.png" alt="overall_profitability" width="300"/></a> |
| Specific movie genres turned out to be highly unprofitable, accounting for a large share of total losses. | <a href="images/analysis_2.png"><img src="images/analysis_2.png" alt="genre_profitability" width="300"/></a> |
| Unprofitable movies were screened for up to 18 months, while profitable movies were rotated out again after only a few months. | <a href="images/analysis_3.png"><img src="images/analysis_3.png" alt="movie_profitability_screentime" width="300"/></a> |

**Recommendation:** focus on profitable genres, find out why money-losing films keep getting screened, and extend the run of profitable titles to capture more of the demand while it's there.

See the [Tableau Dashboard](https://public.tableau.com/app/profile/thorsten.weber/viz/movie_performance_FY24-25).

## Core technologies and stack

The project covers the modern data stack end to end:

* **Data Warehouse**: Snowflake, running as a cloud-native environment with schema management and COPY INTO ingestion.
* **Transformation & Orchestration**: dbt (data build tool), for model definition, testing, documentation, and orchestration.
* **Version Control**: Git and GitHub.
* **Visualization**: Tableau, for the final business performance dashboards.
* **Code Languages**: SQL, Jinja, and YAML.

## Key analytics engineering accomplishments

The pipeline goes beyond writing queries. It builds resilient, well-governed data assets:

* **Data Modeling**: A Medallion Data Model (Raw/Staging/Integration/Consumer) with 10+ dbt models keeps complexity manageable and data lineage clear. The lineage diagram is in the technical description below.

* **Data Quality & Testing**: Tested early and often with built-in dbt tests, custom tests, and tests from the dbt-utils package. Uniqueness and not-null checks run at the source and mart levels. Custom tests such as not_negative cover the financial metrics (tickets_sold, revenue, costs).

* **Code DRYness & Reusability**: Jinja and dbt macros, essentially Python functions for SQL, cut down repetitive code and kept the logic manageable.

* **Cloud Ingestion**: Simulated a real-world scenario using Snowflake's COPY INTO feature to ingest raw data from managed cloud storage, standardizing schemas and column names along the way.

* **Documentation & Governance**: dbt generates structured, readable project documentation and data lineage automatically as part of development.

## Technical project description

This part is for technical readers. It covers the data tools, the steps and methods for cleaning and transforming the data, and the tests on each model.

### Setup and tooling

I worked cloud native this time instead of running dbt Core locally. That let me use the data analysis features built into Snowflake for the exploratory data analysis (EDA). The setup:

* Created new Snowflake environment
    * database and different schemas for development and production
    * data storage for staging of raw data
    * data type for import of the csv files
* Created new dbt account in dbt cloud
    * connection to Snowflake
    * setting up two environments for dev and prod
    * integration with GitHub for version control
    * added packages dbt-utils (tests) and dbt-date (date dimension)

### Exploring the data

The first EDA already showed these anomalies:

* missing values in various qualitative but also in numeric fields
* records with no matching data in other tables
* fully and partly duplicated data in invoices
* costs so high that revenue can't cover them, which creates high losses

The model sections below describe how I fixed nearly all of them. No cleaning step can fix the high costs. Their cause needs further investigation.

### ETL pipeline: ingestion in Snowflake

Snowflake can connect directly to cloud storage providers and read source files in formats like CSV or Parquet. That is the typical real-life scenario. We were given 5 CSV files, so I simulated the cloud storage ingestion: I created Snowflake-managed cloud storage and uploaded the CSV files to it.

**Steps**:
* Identify the columns required
* DDL scripts to create schema `raw` as well as five `tables`
* Normalize and standardise column and table names
* Use COPY INTO scripts to upload selected columns into tables

[snowflake_setup_ingestion.sql](models/ingestion/snowflake_setup_ingestion.sql)

**Tests** applied:
* not_null
* custom not_negative for tickets_sold, revenue and costs data
* custom test that checks whether date columns hold recent values
* unique test for movie_ids in movies source
* check for primary keys and foreign keys consistency across sources

### Transformation process using dbt

This lineage shows how the models work together. Use it as a reference for the sections below.

![Show the model lineage.](images/models_lineage.png)

#### ETL pipeline: staging

Staging covers basic data type conversions and cleaning. By convention, this step has no big transformations.

Applied **transformations and cleaning**:
* `stg_sales_cinema_01 and stg_sales_cinema_02`:
    * aggregated data to monthly granularity
    * added a feature that identifies which cinema the sales data comes from
* `stg_sales_cinema_03`:
    * data is already monthly. The model still aggregates, so the pipeline holds if cinema three delivers daily data in the future
* `stg_movie_catalog`:
    * applied trim and initcap or upper to string columns for data quality
    * imputed missing values in string columns with 'unknown'
    * found missing values in movie_length_min and left them as NULL (not imputed)
* `stg_invoices`:
    * eliminated redundant invoice information
    * also applied trim and initcap for string columns
    * applied date_trunc(MONTH, ..) to invoice_date columns to prepare for monthly aggregation
    * extracted numeric values out of string columns (i.e. movie_budget and cinema_id)

**Tests** applied: mainly not_null, a custom not_negative test, and a custom test that checks whether date columns hold recent values. An accepted_values test checks for correct cinema_ids.

#### ETL pipeline: integration

* `int_movie_sales`: Unioned all sales data from different movie theatres into one table.
* `int_movie_rental_costs`: Joined invoice data with qualitative movie information from stg_movie_catalog.

**Tests** applied: none, because this layer doesn't change the data.

#### ETL pipeline: consumer

The consumer layer has two models because they differ in granularity. One holds time-series data. The other aggregates by movie and cinema. It presents KPIs to assess and compare movie performance, such as avg_tickets_sold and total_profit.

* `mrt_movies_performance`: time-series data on monthly level
    * used full outer join for models int_movie_rental_costs with int_movie_sales
    * imputed missing values in int_movie_rental_costs with the previous month's information
    * added features screening_months_count and screening_duration_in_months, which later models need
* `mrt_movies_performance_incl_kpis`: aggregated on movie and cinema
    * added the feature *first_month_on_screen* and calculated *total_brutto_profit* (i.e. revenue minus rental_costs, before infrastructure and personnel)
    * added KPIs to compare movie performance:
        * tickets_sold_per_month
        * movie_rental_costs_per_month
        * avg_brutto_profit
        * brutto_profit_percent (a kind of ROI)

**Tests** applied: mainly not_null, not_negative or accepted_values on all fields, to safeguard data quality at mart level.

## License

MIT License, copyright (c) 2025 Thorsten Weber. See [LICENSE](LICENSE).
