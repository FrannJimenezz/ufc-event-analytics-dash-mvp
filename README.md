# UFC Event Analytics Pipeline - Dash MVP
### By Fran Jimenez

## Project Overview

This project is a Minimum Viable Product (MVP) analytics dashboard for UFC event and fighter data.

The workflow extracts UFC event records from TheSportsDB API, processes and validates the data through a Python ETL pipeline, loads normalized tables into Supabase PostgreSQL, and presents refreshed analytics through an interactive Dash application.

The dashboard demonstrates how the deliverables from Weeks 1-3 connect into the Week 4 analytics application:

1. **Week 1:** API extraction and processed UFC event datasets
2. **Week 2:** Normalized Supabase PostgreSQL schema
3. **Week 3:** Automated Python ETL workflow, incremental snapshots, and data-quality checks
4. **Week 4:** Interactive Dash MVP connected to PostgreSQL

---

## Data Engineering Workflow

```text
TheSportsDB UFC API
        `
Python ETL: Extract -> Clean -> Normalize -> Transform -> Validate
        `
Processed CSV exports and incremental raw snapshot
        `
Supabase PostgreSQL relational schema
        `
Dash interactive analytics MVP
```

### PostgreSQL Tables

` Table ` Description `
`---`---`
` `dim_events` ` One row per UFC event `
` `dim_fighters` ` One row per normalized fighter `
` `fact_fighter_appearances` ` Fighter appearance records for completed events `
` `fighter_stats_enrichment` ` UFCStats fighter profile and performance metrics `

---

## Dashboard Features

The Dash application contains three organized views.

### 1. Event Overview

The Event Overview page provides:

- Total UFC events KPI
- Past events KPI
- Upcoming events KPI
- Countries represented KPI
- Event-year filter
- Event-type filter
- Country filter
- UFC events by year chart
- Events by category chart
- Interactive event tracker table

### 2. Fighter Analytics

The Fighter Analytics page provides:

- Fighter selection dropdown
- Fighter record KPI
- Height KPI
- Weight KPI
- Reach KPI
- Stance KPI
- Performance-metric chart
- Selected fighter event-history table

### 3. Pipeline Architecture & Scope

The architecture page documents:

- TheSportsDB UFC API extraction
- Python ETL workflow
- Processed CSV exports
- Incremental raw snapshot
- Supabase PostgreSQL relational schema
- Dash analytics MVP
- Future scalability opportunities

---

## Current Verified Data Snapshot

During the final Week 4 verification, the Supabase PostgreSQL database contained:

` Metric ` Value `
`---`---:`
` UFC events ` 117 `
` Fighters ` 149 `
` Fighter appearances ` 224 `
` Fighter enrichment records ` 79 `
` Upcoming events confirmed in PostgreSQL ` 10 `
` Critical data-quality failures ` 0 `
` Warning-level failures ` 1 `
` Passed data-quality checks ` 14 `

The warning-level issue is expected because some future UFC events have been scheduled before both fighters have been officially announced.

---

## Business Insights

The dashboard supports several useful insights:

1. UFC events are distributed across multiple countries, showing the geographic reach of the organization.
2. The event overview page makes it possible to compare activity by year and by event category.
3. The future-date API scan expands the upcoming UFC schedule through August 29, 2026.
4. Fighter enrichment records provide profile information and performance metrics such as strikes landed per minute, strikes absorbed per minute, takedown average, and submission average.
5. Completed historical events retain fighter appearance records, while future events with incomplete matchup announcements are flagged as warnings rather than stopping the ETL pipeline.
6. The data-quality validation completed with zero critical failures.

---

## Requirements

Install the project dependencies with:

```bash
pip install -r requirements.txt
```

The application uses:

- Dash
- Dash AG Grid
- Plotly
- pandas
- SQLAlchemy
- psycopg2
- python-dotenv

---

## Supabase PostgreSQL Configuration

The application connects to Supabase PostgreSQL through an environment variable:

```text
SUPABASE_DB_URL
```

Do not place the database password or the full Supabase connection string inside GitHub.

### Windows Anaconda Prompt Example

Set the connection variable locally before launching the app:

```bat
set "SUPABASE_DB_URL=YOUR_PRIVATE_SUPABASE_CONNECTION_STRING"
```

Confirm that the variable is configured:

```bat
python -c "import os; print('SUPABASE_DB_URL configured:', bool(os.getenv('SUPABASE_DB_URL')))"
```

Expected result:

```text
SUPABASE_DB_URL configured: True
```

---

## How to Run the Dash App

From the project folder:

```bat
cd /d "PATH_TO_YOUR_PROJECT_FOLDER"
```

Install the required packages:

```bat
pip install -r requirements.txt
```

Compile the Dash source code:

```bat
python -m py_compile app.py
```

Launch the application:

```bat
python app.py
```

Open the local dashboard in a browser:

```text
http://127.0.0.1:8050/
```

Click **Refresh Database** in the upper-right corner to reload the latest PostgreSQL records.

---

## Screenshots

### Event Overview

![Event Overview](screenshots/01_event_overview.png)

### Fighter Analytics

![Fighter Analytics](screenshots/02_fighter_analytics.png)

### Pipeline Architecture and Scope

![Pipeline Architecture](screenshots/03_pipeline_architecture.png)

### Supabase Upcoming Events Validation

![Supabase Upcoming Events](screenshots/04_supabase_upcoming_events.png)

### Supabase Final ETL Row Counts

![Supabase Row Counts](screenshots/05_supabase_row_counts.png)

### Data-Quality Validation

![Data Quality Validation](screenshots/06_data_quality_validation.png)

---

## Data-Quality Validation

The Week 3 ETL workflow validates:

- non-empty event tables
- non-null event IDs
- unique event IDs
- valid event dates
- non-null fighter values
- unique fighter values
- unique event and fighter-position combinations
- exactly two fighter rows for completed historical events
- standardized fighter-position values
- valid event foreign keys
- valid fighter foreign keys
- fighter-enrichment availability

Final validation results:

```text
CRITICAL FAILURES: 0
WARNING-LEVEL FAILURES: 1
PASSED CHECKS: 14
```

The warning is expected because some future UFC matchups are waiting for both fighters to be officially announced.

---

## Security Notes

The `.env` file is for local use only and must not be uploaded to GitHub.

The repository includes:

```text
.env.example
.gitignore
```

The `.env.example` file documents the expected environment-variable name without exposing credentials.

---

## Future Enhancements

Future improvements could include:

- automated scheduled ETL refreshes
- deployment to a hosted analytics platform
- a warehouse or data-lake storage layer for larger datasets
- additional fighter analytics
- expanded data-quality monitoring
- enhanced Power BI reporting for portfolio and presentation use