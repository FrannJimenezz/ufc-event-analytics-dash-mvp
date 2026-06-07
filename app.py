"""
UFC Event Analytics Pipeline — Week 4 Dash MVP

Purpose
-------
Run an interactive Dash analytics application connected to the Supabase
PostgreSQL database populated by the Week 3 ETL pipeline.

Security
--------
Do not store database passwords in this file. Set SUPABASE_DB_URL in a local
.env file or as an operating-system environment variable.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import dash_ag_grid as dag
import pandas as pd
import plotly.express as px
from dash import Dash, Input, Output, State, dcc, html
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.pool import NullPool

load_dotenv()

DATABASE_URL = os.getenv("SUPABASE_DB_URL", "").strip()


def create_database_engine() -> Engine | None:
    """Create one reusable SQLAlchemy engine for the application process."""
    if not DATABASE_URL:
        return None
    return create_engine(
        DATABASE_URL,
        poolclass=NullPool,
        pool_pre_ping=True,
        future=True,
    )


ENGINE = create_database_engine()


def read_query(query: str) -> pd.DataFrame:
    """Run a read-only PostgreSQL query and return a dataframe."""
    if ENGINE is None:
        raise RuntimeError(
            "SUPABASE_DB_URL is not configured. Create a local .env file from "
            ".env.example, add your private connection URL, and restart the app."
        )

    with ENGINE.connect() as connection:
        return pd.read_sql(text(query), connection)


def load_database_snapshot() -> tuple[dict[str, list[dict[str, Any]]], str]:
    """Load the refreshed relational tables used by the dashboard."""
    events = read_query(
        """
        SELECT
            event_id,
            event_name,
            event_date,
            event_year,
            event_month_name,
            event_type,
            event_category,
            country,
            city,
            venue,
            event_location,
            media_available,
            record_quality_score,
            record_quality_status
        FROM dim_events
        ORDER BY event_date, event_id;
        """
    )

    fighters = read_query(
        """
        SELECT
            fighter,
            fighter_key,
            fighter_display_name
        FROM dim_fighters
        ORDER BY fighter_display_name;
        """
    )

    appearances = read_query(
        """
        SELECT
            appearance_id,
            event_id,
            fighter,
            event_name,
            event_date,
            event_year,
            event_type,
            event_category,
            country,
            venue,
            fighter_position
        FROM fact_fighter_appearances
        ORDER BY event_date, event_id, fighter_position;
        """
    )

    fighter_stats = read_query(
        """
        SELECT
            fighter,
            fighter_full_name,
            record,
            height,
            weight,
            reach,
            stance,
            slpm,
            sapm,
            td_avg,
            sub_avg,
            pull_status
        FROM fighter_stats_enrichment
        ORDER BY fighter_full_name;
        """
    )

    for frame in [events, appearances]:
        if "event_date" in frame.columns:
            frame["event_date"] = pd.to_datetime(frame["event_date"], errors="coerce")
            frame["event_date"] = frame["event_date"].dt.strftime("%Y-%m-%d")

    payload = {
        "events": events.to_dict("records"),
        "fighters": fighters.to_dict("records"),
        "appearances": appearances.to_dict("records"),
        "fighter_stats": fighter_stats.to_dict("records"),
    }

    loaded_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    status = (
        f"Database refresh completed at {loaded_at}. "
        f"Loaded {len(events)} events, {len(fighters)} fighters, "
        f"{len(appearances)} fighter appearances, and {len(fighter_stats)} "
        "fighter enrichment records."
    )
    return payload, status


def blank_snapshot() -> dict[str, list[dict[str, Any]]]:
    """Return an empty structure so the app can still open if setup is incomplete."""
    return {
        "events": [],
        "fighters": [],
        "appearances": [],
        "fighter_stats": [],
    }


try:
    INITIAL_SNAPSHOT, INITIAL_STATUS = load_database_snapshot()
except Exception as exc:  # Keep the UI available for setup troubleshooting.
    INITIAL_SNAPSHOT = blank_snapshot()
    INITIAL_STATUS = f"Database connection setup required: {exc}"


def dataframe(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Convert stored records to a dataframe without failing on empty inputs."""
    return pd.DataFrame(records or [])


def filtered_events(
    snapshot: dict[str, list[dict[str, Any]]],
    years: list[int] | None,
    event_types: list[str] | None,
    countries: list[str] | None,
) -> pd.DataFrame:
    """Filter event records using dashboard selections."""
    events = dataframe(snapshot.get("events", []))
    if events.empty:
        return events

    if years:
        events = events[events["event_year"].isin(years)]
    if event_types:
        events = events[events["event_type"].isin(event_types)]
    if countries:
        events = events[events["country"].isin(countries)]
    return events


def kpi_card(label: str, value_id: str) -> html.Div:
    """Create a consistent summary-metric card."""
    return html.Div(
        [
            html.Div(label, className="kpi-label"),
            html.Div(id=value_id, className="kpi-value"),
        ],
        className="kpi-card",
    )


event_grid_columns = [
    {"field": "event_date", "headerName": "Date", "minWidth": 115},
    {"field": "event_name", "headerName": "Event", "flex": 2, "minWidth": 230},
    {"field": "event_category", "headerName": "Category", "minWidth": 155},
    {"field": "country", "headerName": "Country", "minWidth": 115},
    {"field": "venue", "headerName": "Venue", "flex": 1, "minWidth": 175},
    {"field": "record_quality_status", "headerName": "Quality", "minWidth": 145},
]

fighter_history_columns = [
    {"field": "event_date", "headerName": "Date", "minWidth": 115},
    {"field": "event_name", "headerName": "Event", "flex": 2, "minWidth": 250},
    {"field": "fighter_position", "headerName": "Position", "minWidth": 120},
    {"field": "venue", "headerName": "Venue", "flex": 1, "minWidth": 180},
]

app = Dash(__name__, title="UFC Event Analytics MVP")
server = app.server

app.layout = html.Div(
    [
        dcc.Store(id="database-snapshot", data=INITIAL_SNAPSHOT),
        html.Header(
            [
                html.Div(
                    [
                        html.H1("UFC Event Analytics Pipeline"),
                        html.P("Dash MVP connected to Supabase PostgreSQL"),
                    ],
                    className="brand-block",
                ),
                html.Button("Refresh Database", id="refresh-database", n_clicks=0),
            ],
            className="app-header",
        ),
        html.Div(INITIAL_STATUS, id="database-status", className="database-status"),
        dcc.Tabs(
            id="main-tabs",
            value="overview",
            children=[
                dcc.Tab(
                    label="Event Overview",
                    value="overview",
                    children=[
                        html.Div(
                            [
                                html.Div(
                                    [
                                        html.H3("Filters"),
                                        html.Label("Event Year"),
                                        dcc.Dropdown(
                                            id="year-filter",
                                            multi=True,
                                            placeholder="All years",
                                        ),
                                        html.Label("Event Type"),
                                        dcc.Dropdown(
                                            id="event-type-filter",
                                            multi=True,
                                            placeholder="All event types",
                                        ),
                                        html.Label("Country"),
                                        dcc.Dropdown(
                                            id="country-filter",
                                            multi=True,
                                            placeholder="All countries",
                                        ),
                                    ],
                                    className="filter-panel",
                                ),
                                html.Div(
                                    [
                                        html.Div(
                                            [
                                                kpi_card("Total UFC Events", "kpi-total-events"),
                                                kpi_card("Past Events", "kpi-past-events"),
                                                kpi_card("Upcoming Events", "kpi-upcoming-events"),
                                                kpi_card("Countries Represented", "kpi-countries"),
                                            ],
                                            className="kpi-grid",
                                        ),
                                        html.Div(
                                            [
                                                dcc.Graph(id="events-by-year-chart"),
                                                dcc.Graph(id="events-by-category-chart"),
                                            ],
                                            className="chart-grid",
                                        ),
                                        html.H3("Event Tracker"),
                                        dag.AgGrid(
                                            id="event-grid",
                                            columnDefs=event_grid_columns,
                                            rowData=[],
                                            defaultColDef={
                                                "sortable": True,
                                                "filter": True,
                                                "resizable": True,
                                            },
                                            dashGridOptions={
                                                "pagination": True,
                                                "paginationPageSize": 10,
                                            },
                                            style={"height": "360px"},
                                        ),
                                    ],
                                    className="main-panel",
                                ),
                            ],
                            className="content-layout",
                        )
                    ],
                ),
                dcc.Tab(
                    label="Fighter Analytics",
                    value="fighter",
                    children=[
                        html.Div(
                            [
                                html.Div(
                                    [
                                        html.H3("Select Fighter"),
                                        dcc.Dropdown(
                                            id="fighter-filter",
                                            placeholder="Choose a fighter",
                                            clearable=False,
                                        ),
                                        html.P(
                                            "Profile statistics come from the UFCStats enrichment table.",
                                            className="helper-text",
                                        ),
                                    ],
                                    className="filter-panel",
                                ),
                                html.Div(
                                    [
                                        html.Div(
                                            [
                                                kpi_card("Record", "fighter-record"),
                                                kpi_card("Height", "fighter-height"),
                                                kpi_card("Weight", "fighter-weight"),
                                                kpi_card("Reach", "fighter-reach"),
                                                kpi_card("Stance", "fighter-stance"),
                                            ],
                                            className="kpi-grid fighter-kpis",
                                        ),
                                        dcc.Graph(id="fighter-metrics-chart"),
                                        html.H3("Selected Fighter Event History"),
                                        dag.AgGrid(
                                            id="fighter-history-grid",
                                            columnDefs=fighter_history_columns,
                                            rowData=[],
                                            defaultColDef={
                                                "sortable": True,
                                                "filter": True,
                                                "resizable": True,
                                            },
                                            dashGridOptions={
                                                "pagination": True,
                                                "paginationPageSize": 8,
                                            },
                                            style={"height": "315px"},
                                        ),
                                    ],
                                    className="main-panel",
                                ),
                            ],
                            className="content-layout",
                        )
                    ],
                ),
                dcc.Tab(
                    label="Pipeline Architecture & Scope",
                    value="architecture",
                    children=[
                        html.Div(
                            [
                                html.H2("Data Engineering Workflow"),
                                html.Div(
                                    [
                                        html.Div("TheSportsDB UFC API", className="architecture-box"),
                                        html.Div("↓", className="architecture-arrow"),
                                        html.Div(
                                            "Week 3 Python ETL: Extract → Clean → Normalize → Transform → Validate",
                                            className="architecture-box wide",
                                        ),
                                        html.Div("↓", className="architecture-arrow"),
                                        html.Div(
                                            "Processed CSV exports + incremental raw snapshot",
                                            className="architecture-box",
                                        ),
                                        html.Div("↓", className="architecture-arrow"),
                                        html.Div(
                                            "Week 2 Supabase PostgreSQL relational schema",
                                            className="architecture-box",
                                        ),
                                        html.Div("↓", className="architecture-arrow"),
                                        html.Div("Week 4 Dash interactive MVP", className="architecture-box"),
                                    ],
                                    className="architecture-flow",
                                ),
                                html.H3("Current Scope and Future Enhancement"),
                                html.P(
                                    "For the current course project, processed CSV files provide a lightweight "
                                    "and reproducible export layer between the Python ETL pipeline and analytics "
                                    "applications. Supabase PostgreSQL provides the relational storage layer "
                                    "used by this Dash MVP. As the project grows, a future enhancement would be "
                                    "to connect analytics applications directly to a warehouse and store larger "
                                    "raw API snapshots in a data lake to improve scalability, governance, and "
                                    "refresh automation."
                                ),
                                html.H3("Relational Tables"),
                                html.Ul(
                                    [
                                        html.Li("dim_events — one row per UFC event"),
                                        html.Li("dim_fighters — one row per normalized fighter"),
                                        html.Li(
                                            "fact_fighter_appearances — two fighter appearance rows per event"
                                        ),
                                        html.Li(
                                            "fighter_stats_enrichment — UFCStats profile and performance metrics"
                                        ),
                                    ]
                                ),
                            ],
                            className="architecture-page",
                        )
                    ],
                ),
            ],
        ),
    ]
)


@app.callback(
    Output("database-snapshot", "data"),
    Output("database-status", "children"),
    Input("refresh-database", "n_clicks"),
    prevent_initial_call=True,
)
def refresh_database(_: int) -> tuple[dict[str, list[dict[str, Any]]], str]:
    """Refresh the application snapshot from PostgreSQL without restarting Dash."""
    try:
        return load_database_snapshot()
    except Exception as exc:
        return dash.no_update, f"Database refresh failed: {exc}"


@app.callback(
    Output("year-filter", "options"),
    Output("event-type-filter", "options"),
    Output("country-filter", "options"),
    Output("fighter-filter", "options"),
    Output("fighter-filter", "value"),
    Input("database-snapshot", "data"),
    State("fighter-filter", "value"),
)
def update_filter_options(
    snapshot: dict[str, list[dict[str, Any]]],
    current_fighter: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], str | None]:
    """Update dropdown choices after a database refresh."""
    events = dataframe(snapshot.get("events", []))
    fighters = dataframe(snapshot.get("fighters", []))

    years = sorted(events.get("event_year", pd.Series(dtype="int64")).dropna().unique().tolist())
    event_types = sorted(events.get("event_type", pd.Series(dtype="object")).dropna().unique().tolist())
    countries = sorted(events.get("country", pd.Series(dtype="object")).dropna().unique().tolist())

    fighter_options: list[dict[str, Any]] = []
    valid_fighters: list[str] = []
    if not fighters.empty:
        fighter_options = [
            {"label": row["fighter_display_name"], "value": row["fighter"]}
            for _, row in fighters.dropna(subset=["fighter"]).iterrows()
        ]
        valid_fighters = [option["value"] for option in fighter_options]

    fighter_value = current_fighter if current_fighter in valid_fighters else (valid_fighters[0] if valid_fighters else None)

    return (
        [{"label": str(year), "value": int(year)} for year in years],
        [{"label": value, "value": value} for value in event_types],
        [{"label": value, "value": value} for value in countries],
        fighter_options,
        fighter_value,
    )


@app.callback(
    Output("kpi-total-events", "children"),
    Output("kpi-past-events", "children"),
    Output("kpi-upcoming-events", "children"),
    Output("kpi-countries", "children"),
    Output("events-by-year-chart", "figure"),
    Output("events-by-category-chart", "figure"),
    Output("event-grid", "rowData"),
    Input("database-snapshot", "data"),
    Input("year-filter", "value"),
    Input("event-type-filter", "value"),
    Input("country-filter", "value"),
)
def update_event_overview(
    snapshot: dict[str, list[dict[str, Any]]],
    years: list[int] | None,
    event_types: list[str] | None,
    countries: list[str] | None,
):
    """Update event KPIs, charts, and table based on dynamic filters."""
    events = filtered_events(snapshot, years, event_types, countries)

    if events.empty:
        blank = px.bar(title="No matching event records")
        return "0", "0", "0", "0", blank, blank, []

    total_events = int(events["event_id"].nunique())

    event_dates = pd.to_datetime(events["event_date"], errors="coerce")
    today = pd.Timestamp.now(tz="UTC").normalize().tz_localize(None)

    past_events = int((event_dates < today).sum())
    upcoming_events = int((event_dates >= today).sum())
    country_count = int(events["country"].dropna().nunique())

    by_year = (
        events.groupby("event_year", dropna=False)["event_id"]
        .nunique()
        .reset_index(name="event_count")
        .sort_values("event_year")
    )
    year_chart = px.bar(
        by_year,
        x="event_year",
        y="event_count",
        labels={"event_year": "Event Year", "event_count": "UFC Events"},
        title="UFC Events by Year",
    )
    year_chart.update_layout(margin=dict(l=20, r=20, t=55, b=20))

    by_category = (
        events.groupby("event_category", dropna=False)["event_id"]
        .nunique()
        .reset_index(name="event_count")
        .sort_values("event_count", ascending=False)
    )
    category_chart = px.bar(
        by_category,
        x="event_count",
        y="event_category",
        orientation="h",
        labels={"event_category": "Category", "event_count": "UFC Events"},
        title="Events by Category",
    )
    category_chart.update_layout(margin=dict(l=20, r=20, t=55, b=20))

    grid_columns = [column["field"] for column in event_grid_columns]
    grid_rows = events.reindex(columns=grid_columns).fillna("").to_dict("records")

    return (
        f"{total_events:,}",
        f"{past_events:,}",
        f"{upcoming_events:,}",
        f"{country_count:,}",
        year_chart,
        category_chart,
        grid_rows,
    )


@app.callback(
    Output("fighter-record", "children"),
    Output("fighter-height", "children"),
    Output("fighter-weight", "children"),
    Output("fighter-reach", "children"),
    Output("fighter-stance", "children"),
    Output("fighter-metrics-chart", "figure"),
    Output("fighter-history-grid", "rowData"),
    Input("database-snapshot", "data"),
    Input("fighter-filter", "value"),
)
def update_fighter_analytics(
    snapshot: dict[str, list[dict[str, Any]]],
    selected_fighter: str | None,
):
    """Update fighter profile metrics and event history without restarting the app."""
    stats = dataframe(snapshot.get("fighter_stats", []))
    appearances = dataframe(snapshot.get("appearances", []))

    blank_chart = px.bar(title="Choose a fighter with an enrichment profile")
    if not selected_fighter:
        return "—", "—", "—", "—", "—", blank_chart, []

    profile = stats[stats["fighter"] == selected_fighter] if not stats.empty else pd.DataFrame()
    history = (
        appearances[appearances["fighter"] == selected_fighter].copy()
        if not appearances.empty
        else pd.DataFrame()
    )

    if profile.empty:
        return "—", "—", "—", "—", "—", blank_chart, history.fillna("").to_dict("records")

    row = profile.iloc[0]
    metrics = pd.DataFrame(
        {
            "metric": ["SLpM", "SApM", "TD Avg.", "Sub. Avg."],
            "value": [row.get("slpm"), row.get("sapm"), row.get("td_avg"), row.get("sub_avg")],
        }
    )
    metrics["value"] = pd.to_numeric(metrics["value"], errors="coerce")
    metrics = metrics.dropna(subset=["value"])

    metric_chart = px.bar(
        metrics,
        x="metric",
        y="value",
        labels={"metric": "Performance Metric", "value": "Value"},
        title=f"Performance Metrics: {row.get('fighter_full_name') or selected_fighter}",
    )
    metric_chart.update_layout(margin=dict(l=20, r=20, t=55, b=20))

    history_columns = [column["field"] for column in fighter_history_columns]
    history_rows = history.reindex(columns=history_columns).fillna("").to_dict("records")

    return (
        row.get("record") or "—",
        row.get("height") or "—",
        row.get("weight") or "—",
        row.get("reach") or "—",
        row.get("stance") or "—",
        metric_chart,
        history_rows,
    )


if __name__ == "__main__":
    app.run(debug=True)
