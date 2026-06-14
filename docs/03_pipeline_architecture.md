\# Pipeline Architecture



\## Architecture Overview



The project follows this pipeline flow:



1\. Extract UFC event data from TheSportsDB API

2\. Clean and normalize event records using Python

3\. Create derived analytics fields

4\. Build relational tables

5\. Validate data quality

6\. Load final tables into Supabase PostgreSQL

7\. Export reporting-ready CSV files

8\. Visualize the data in Power BI and Dash



\## Tools Used



\- Python

\- Pandas

\- SQLAlchemy

\- Supabase PostgreSQL

\- Power BI

\- Plotly Dash

\- GitHub



\## Final Reporting Layers



The project includes two reporting outputs:



\- Power BI dashboard for polished analytics reporting

\- Dash MVP connected to Supabase PostgreSQL for interactive web-based exploration

