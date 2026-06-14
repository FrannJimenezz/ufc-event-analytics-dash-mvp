# UFC Event Analytics Pipeline

## Project Overview

This project is an end-to-end data engineering and analytics pipeline for UFC event data. The pipeline extracts UFC event records, cleans and normalizes the data, loads relational tables into Supabase PostgreSQL, and visualizes the results through Power BI and a Dash MVP.

The final product demonstrates the full pipeline from source data to executive-ready reporting.

## Business Problem

UFC event data is available through external sources, but the raw data is not immediately ready for analysis. Event records may require cleaning, fighter names may need normalization, and future events may have incomplete matchup details.

This project answers the question:

**How can UFC event data be transformed into a reliable analytics product for event tracking, fighter analysis, and pipeline-quality monitoring?**

## Final Verified Snapshot

| Metric | Final Count |
|---|---:|
| UFC events | 117 |
| Past events | 107 |
| Upcoming events | 10 |
| Countries represented | 13 |
| Unique venues | 30 |
| Normalized fighters | 134 |
| Fighter appearances | 224 |
| Fighter enrichment profiles | 79 |
| Critical validation failures | 0 |
| Warning-level checks | 1 |
| Passed validation checks | 14 |

The remaining warning is expected because some upcoming UFC events are still waiting for two officially announced fighters.

## Data Sources

### Primary Source

TheSportsDB API was used to extract UFC event data, including:

- Event names
- Event dates
- Countries
- Cities
- Venues
- Event metadata

### Enrichment Source

Fighter statistics were enriched where available using UFCStats-related data. These enrichment fields include:

- Fighter record
- Height
- Weight
- Reach
- Stance
- Significant strikes landed per minute
- Significant strikes absorbed per minute
- Takedown average
- Submission average

## Pipeline Architecture

The project follows this workflow:

1. Extract UFC event data from TheSportsDB API
2. Clean and normalize event records using Python
3. Create derived analytics fields
4. Build relational tables
5. Run validation and data-quality checks
6. Load final tables into Supabase PostgreSQL
7. Export reporting-ready CSV files
8. Build Power BI dashboards
9. Build a Dash MVP connected to Supabase

## Database Schema

The pipeline produces the following core relational tables:

### `dim_events`

One row per UFC event.

Key fields:

- `event_id`
- `event_name`
- `event_date`
- `event_year`
- `event_type`
- `event_category`
- `country`
- `city`
- `venue`
- `record_quality_status`

### `dim_fighters`

One normalized row per fighter.

Key fields:

- `fighter`
- `fighter_display_name`

### `fact_fighter_appearances`

One row per fighter appearance in an event.

Key fields:

- `appearance_id`
- `event_id`
- `fighter`
- `event_name`
- `event_date`
- `fighter_position`

### `fighter_stats_enrichment`

Optional fighter enrichment data where a UFCStats profile was available.

Key fields:

- `fighter`
- `fighter_full_name`
- `record`
- `height`
- `weight`
- `reach`
- `stance`
- `slpm`
- `sapm`
- `td_avg`
- `sub_avg`

## Data Quality Framework

The project validates:

- Row counts
- Duplicate records
- Missing event IDs
- Missing event dates
- Missing fighter names
- Event-to-fighter relationship integrity
- Two-fighter event structure where available
- Fighter-name normalization
- Fighter-position labels
- Enrichment availability
- Supabase table loads

Final validation results:

- Critical failures: 0
- Warning-level failures: 1
- Passed validation checks: 14
- Fighter-name variants remaining: 0
- Fighter-position labels preserved: Fighter 1 and Fighter 2

## Power BI Dashboard

The Power BI report includes three pages:

### 1. UFC API Pipeline Overview

This page summarizes the event pipeline with:

- Total UFC events
- Past events
- Upcoming events
- Countries represented
- Unique venues
- Event map
- Event schedule tracker
- Country and venue filtering

### 2. UFC Fighter Metrics & Stats

This page provides fighter-level analytics for fighters with available enrichment profiles.

It includes:

- Fighter selector
- Fighter profile cards
- Performance metrics chart
- Event history table
- Metric guide

### 3. Data Quality & Pipeline Health

This page summarizes the reliability of the pipeline.

It includes:

- Events validated
- Fighter appearances
- Normalized fighters
- Enriched profiles
- Validation summary
- Known warning explanation

## Dash MVP

The repository also includes a Dash MVP connected to Supabase PostgreSQL.

Dash features include:

- Event overview
- Fighter analytics
- Pipeline architecture and scope page
- Database refresh button
- Supabase-backed data access

## Repository Structure

```text
ufc-event-analytics-dash-mvp/
│
├── app.py
├── README.md
├── requirements.txt
├── .gitignore
├── .env.example
│
├── assets/
├── data/
│   └── sample/
│
├── docs/
│   ├── 01_project_proposal.md
│   ├── 02_data_source_plan.md
│   ├── 03_pipeline_architecture.md
│   ├── 04_database_schema.md
│   ├── 05_validation_framework.md
│   └── 06_business_insights.md
│
├── logs/
│   └── sample_etl_validation_output.txt
│
├── powerbi/
│   └── UFC_Event_Analytics_Pipeline_FINAL.pbix
│
├── presentation/
│
├── screenshots/
│
├── scripts/
│   ├── database/
│   ├── etl/
│   └── validation/
│
└── sql/