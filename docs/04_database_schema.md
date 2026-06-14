\# Database Schema



\## Main Tables



\### dim\_events



Stores one record per UFC event.



Key fields:

\- event\_id

\- event\_name

\- event\_date

\- event\_year

\- event\_type

\- event\_category

\- country

\- city

\- venue

\- record\_quality\_status



\### dim\_fighters



Stores one normalized fighter record.



Key fields:

\- fighter

\- fighter\_display\_name



\### fact\_fighter\_appearances



Stores fighter-event participation records.



Key fields:

\- appearance\_id

\- event\_id

\- fighter

\- event\_name

\- event\_date

\- fighter\_position



\### fighter\_stats\_enrichment



Stores enriched UFCStats fighter-profile data when available.



Key fields:

\- fighter

\- fighter\_full\_name

\- record

\- height

\- weight

\- reach

\- stance

\- slpm

\- sapm

\- td\_avg

\- sub\_avg



\## Relationship Logic



\- `dim\_events\[event\_id]` connects to `fact\_fighter\_appearances\[event\_id]`

\- `dim\_fighters\[fighter]` connects to `fact\_fighter\_appearances\[fighter]`

\- `dim\_fighters\[fighter]` connects to `fighter\_stats\_enrichment\[fighter]`



\## Final Verified Row Counts



\- dim\_events: 117

\- dim\_fighters: 134

\- fact\_fighter\_appearances: 224

\- fighter\_stats\_enrichment: 79

