# Hospital Patient Flow & Billing Analytics

An end-to-end healthcare data engineering and analytics project built with **Databricks, PySpark, Delta Lake, Lakeflow Spark Declarative Pipelines (SDP), and Databricks AI/BI Dashboards**.

The project transforms four synthetic hospital CSV datasets into validated, analytics-ready data. It follows the **Medallion Architecture (Bronze → Silver → Gold)** to help hospital teams understand outpatient appointment performance, doctor workload, inpatient bed utilization, and billing collections across multiple branches.

> **Data privacy:** All included datasets are synthetic and were created for learning and portfolio demonstration. They do not contain real patient information.

## Business problem

Hospital operational data is stored in separate files, making it difficult to answer important questions consistently:

- How many appointments are completed, cancelled, or missed?
- How long do patients wait before a consultation, and which branches or departments experience the longest waits?
- Which doctors handle the highest appointment workload?
- How many admissions and beds are used across ward types, and how long do patients stay?
- How much has been billed, covered by insurance, and paid by patients? How much remains outstanding?
- Which source records are invalid or duplicated and should be excluded from reporting?

This project builds a repeatable pipeline to ingest, clean, validate, aggregate, and report on the data.

## Architecture

```text
Four source CSV files
        │
        ▼
Bronze – Raw ingestion with Databricks Auto Loader
        │
        ▼
Silver – Standardization, type conversion and data-quality validation
        │                         │
        ▼                         ▼
Valid records              Rejected records + reasons
        │
        ▼
Gold – Business-level analytics tables
        │
        ▼
Databricks AI/BI Dashboard

Orchestration: Databricks Workflows
Storage: Delta Lake
```

### Technology stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering and analytics platform |
| Python / PySpark | Data ingestion, transformation and aggregation |
| Delta Lake | Storage format for pipeline tables |
| Auto Loader (`cloudFiles`) | Incremental file ingestion into Bronze |
| Lakeflow Spark Declarative Pipelines | Declarative pipeline and dataset dependencies |
| Databricks Workflows | Pipeline orchestration and optional validation task |
| Databricks AI/BI Dashboards | Reporting and visualization |

## Source datasets

The project uses four CSV files covering January–June 2026 for three hospital branches: Pune, Mumbai, and Bengaluru.

| File | Source rows | Columns | Description |
|---|---:|---:|---|
| `patients.csv` | 606 | 7 | Patient master information |
| `appointments.csv` | 3,008 | 13 | Outpatient appointments and visit timestamps |
| `admissions.csv` | 704 | 10 | Inpatient admissions, ward and bed details |
| `billing.csv` | 2,800 | 12 | Consultation/admission bills and payment information |

The datasets are related through patient, appointment, admission, and bill identifiers. The supplied data intentionally includes quality issues such as duplicate identifiers, missing values, invalid dates, inconsistent payment statuses, and invalid amounts.

## Pipeline implementation

The main implementation is in [`Pipeline_implementation.py`](Pipeline_implementation.py). It defines the Bronze, Silver, and Gold datasets in one Lakeflow SDP Python source file.

### 1. Bronze – Raw ingestion

- Reads each CSV using Spark Auto Loader (`cloudFiles`).
- Keeps source columns as strings and preserves the original source values.
- Adds `ingestion_timestamp` and `source_file_name` metadata.
- Creates four streaming tables:

  - `bronze_patients`
  - `bronze_appointments`
  - `bronze_admissions`
  - `bronze_billing`

### 2. Silver – Cleansing and validation

The Silver layer trims and standardizes text, safely converts dates/timestamps/numeric fields, checks business rules, and detects duplicate business keys. Each source has three outputs:

- A validated staging dataset with `record_status` and `validation_reason`.
- A valid dataset containing records that pass all checks.
- A rejected dataset containing invalid records and a `rejected_timestamp`.

Examples of validation include required identifiers, allowed status values, valid visit/admission timestamps, unique IDs, non-negative billing amounts, payment-status consistency, and insurance-plus-payment totals not exceeding the bill total. If a record fails multiple checks, all applicable reason codes are retained in `validation_reason`.

**Silver tables**

| Dataset | Validated | Valid | Rejected |
|---|---|---|---|
| Patients | `silver_patients_validated` | `silver_patients` | `silver_patients_rejected` |
| Appointments | `silver_appointments_validated` | `silver_appointments` | `silver_appointments_rejected` |
| Admissions | `silver_admissions_validated` | `silver_admissions` | `silver_admissions_rejected` |
| Billing | `silver_billing_validated` | `silver_billing` | `silver_billing_rejected` |

With the supplied datasets, the documented reconciliation is:

| Dataset | Bronze rows | Valid rows | Rejected rows |
|---|---:|---:|---:|
| Patients | 606 | 580 | 26 |
| Appointments | 3,008 | 2,958 | 50 |
| Admissions | 704 | 676 | 28 |
| Billing | 2,800 | 2,757 | 43 |

For each dataset, **Bronze rows = valid rows + rejected rows**.

### 3. Gold – Business analytics

Four aggregated materialized views are created from validated Silver data:

| Gold table | Purpose |
|---|---|
| `gold_appointment_performance` | Appointment counts, waiting time, delay, consultation duration and no-show rate by date, branch and department |
| `gold_doctor_workload` | Doctor appointment workload, completed visits, unique patients and average consultation time |
| `gold_bed_utilization` | Admissions, distinct beds used, current admissions and length of stay by date, branch and ward |
| `gold_billing_summary` | Bills, billed amount, insurance coverage, patient payments, outstanding amount and collection rate |

Key metric definitions include:

- **No-show rate:** no-show appointments ÷ total appointments × 100.
- **Average wait:** consultation start time − patient check-in time, for completed appointments.
- **Average delay:** consultation start time − scheduled time, for completed appointments.
- **Average consultation time:** consultation end time − consultation start time.
- **Length of stay:** discharge time − admission time, for discharged patients.
- **Outstanding amount:** total bill − insurance covered − amount paid.
- **Collection rate:** (insurance covered + amount paid) ÷ total billed × 100.

## Dashboard

The Databricks AI/BI Dashboard is organized into three reporting pages.

### Appointment Experience

KPIs and visuals include total and completed appointments, no-show rate, average waiting time, daily appointment trends, no-show rate by department, average wait by branch, and appointment status distribution.

![Appointment Experience dashboard](Screenshots/Appointment%20expeirence.png)

### Doctors and Bed Use

Includes doctor workload, consultation duration, completion rate by department, admissions by ward type, and average length of stay.

![Doctors and bed use dashboard](Screenshots/Doctors%20and%20bed%20use.png)

### Billing and Collections

Includes total billed, insurance covered, patient paid, outstanding amount, collection rate, billing trends, outstanding amount by branch, collection rate by insurance type, and billing by bill type.

![Billing and collection dashboard](Screenshots/Billing%20and%20collection%20dashboard.png)

The dashboard documentation also describes global filters for relevant date fields, branch, department, doctor, ward type, bill type, and insurance type.

## Results from the supplied synthetic data

The following are documented expected results for the supplied dataset and can be used to validate the Gold tables and dashboard:

| Metric | Result |
|---|---:|
| Valid appointments | 2,958 |
| Completed / no-show / cancelled appointments | 2,347 / 305 / 306 |
| Overall no-show rate | 10.31% |
| Overall average wait | 18.45 minutes |
| Valid admissions | 676 |
| Average length of stay | 84.9 hours |
| Total billed amount | 42,389,839.91 |
| Insurance covered | 25,174,987.62 |
| Patient paid | 12,702,556.98 |
| Outstanding amount | 4,512,295.31 |
| Collection rate | 89.36% |

## Repository structure

```text
Hospital-Patient-Flow-Billing-Analytics/
├── Datasets/
│   ├── admissions.csv
│   ├── appointments.csv
│   ├── billing.csv
│   └── patients.csv
├── Screenshots/
│   ├── Appointment expeirence.png
│   ├── Billing and collection dashboard.png
│   ├── Doctors and bed use.png
│   ├── Global Filters.png
│   ├── healthcare_analytics_workflow.png
│   └── park Declarative Pipeline.png
├── Hospital_Analytics_Project_Documentation.docx.pdf
├── Pipeline_implementation.py
└── README.md
```

## Running the project in Databricks

This repository contains the datasets, pipeline source, documentation, and dashboard screenshots. The pipeline is designed to run in a Databricks environment with Lakeflow Spark Declarative Pipelines support; it is not a standalone local PySpark script.

1. Create or select a Databricks workspace with the required Lakeflow Spark Declarative Pipelines capability.
2. Create the `healthcare` catalog, the `healthcare_schema` schema, and a `landing` volume as described in the project documentation.
3. Upload the four CSV files from `Datasets/` to the landing volume.
4. Open `Pipeline_implementation.py` and update `SOURCE_PATH` if your Volume path differs. The current value is `/Volumes/healthcare/healthcare_schema/landing/`.
5. Create a Lakeflow Spark Declarative Pipeline using Python, target catalog `healthcare`, and target schema `default`; add `Pipeline_implementation.py` as the pipeline source.
6. Run the pipeline. It creates the Bronze, Silver, and Gold datasets and resolves their dependencies.
7. Validate row counts and reconciliation across Bronze, Silver valid, and Silver rejected datasets.
8. Create a Databricks Workflow to run the pipeline and, if desired, a post-pipeline validation notebook.
9. Build or import a Databricks AI/BI Dashboard using the four Gold tables. The screenshots in `Screenshots/` show the dashboard and workflow/pipeline views.

**Expected source formats:** dates use `yyyy-MM-dd`, and timestamps use `yyyy-MM-dd HH:mm:ss`. Update the parsing formats in the pipeline if your source files use different formats.

## Assumptions and scope

- The input data is synthetic and covers January to June 2026.
- The pipeline uses the documented date and timestamp formats.
- Bed capacity is not included in the source data, so the project reports distinct beds used rather than a true bed-occupancy percentage.
- Some patient and appointment relationships are optional (for example, emergency admissions may not have an appointment).
- The documented Silver validations do not constitute a complete referential-integrity check across every dataset.
- Clinical records, real-time bed tracking, machine learning/no-show prediction, complex change data capture, and advanced real-time monitoring are outside this project's scope.
- Databricks AI/BI Dashboard is the primary reporting option; Power BI is noted as an alternative.

## Project documentation

For detailed setup instructions, validation rules, table definitions, workflow guidance, metric definitions, and business questions, see [`Hospital_Analytics_Project_Documentation.docx.pdf`](Hospital_Analytics_Project_Documentation.docx.pdf).

## Author

**Geethika**

---

If you find this project useful, feel free to ⭐ the repository.
