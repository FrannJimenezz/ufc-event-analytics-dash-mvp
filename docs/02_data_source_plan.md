\# Data Source Plan



\## Primary Source



The main data source is TheSportsDB API, which provides UFC event records including event names, dates, countries, venues, and event metadata.



\## Enrichment Source



Fighter statistics were enriched using UFCStats-related data where available. Enrichment fields include profile attributes and performance metrics such as striking rate, strike absorption rate, takedown average, and submission average.



\## Data Scope



The final dataset contains UFC events from 2020 through upcoming 2026 events.



\## Key Output Tables



\- `dim\_events`

\- `dim\_fighters`

\- `fact\_fighter\_appearances`

\- `fighter\_stats\_enrichment`



\## Known Data Limitations



Some upcoming events do not yet have two officially announced fighters. This is expected because future event details may be incomplete at the source.

