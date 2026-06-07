-- UFC Event Analytics Pipeline: Supabase verification queries

-- 1. Confirm table row counts
SELECT 'dim_events' AS table_name, COUNT(*) AS row_count
FROM dim_events
UNION ALL
SELECT 'dim_fighters', COUNT(*)
FROM dim_fighters
UNION ALL
SELECT 'fact_fighter_appearances', COUNT(*)
FROM fact_fighter_appearances
UNION ALL
SELECT 'fighter_stats_enrichment', COUNT(*)
FROM fighter_stats_enrichment;

-- 2. Confirm exactly two fighter appearance rows per event
SELECT event_id, event_name, COUNT(*) AS fighter_rows
FROM fact_fighter_appearances
GROUP BY event_id, event_name
HAVING COUNT(*) <> 2;

-- 3. Confirm that appearance rows have valid fighter relationships
SELECT COUNT(*) AS orphan_fighter_rows
FROM fact_fighter_appearances AS appearances
LEFT JOIN dim_fighters AS fighters
    ON appearances.fighter = fighters.fighter
WHERE fighters.fighter IS NULL;

-- 4. Confirm that appearance rows have valid event relationships
SELECT COUNT(*) AS orphan_event_rows
FROM fact_fighter_appearances AS appearances
LEFT JOIN dim_events AS events
    ON appearances.event_id = events.event_id
WHERE events.event_id IS NULL;
