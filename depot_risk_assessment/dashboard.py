"""Streamlit page. The numbers come from dashboard_data.py."""

import datetime
import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from depot_risk_assessment.dashboard_data import (
    breakdown,
    consolidated_positions,
    filter_positions,
    positions_csv,
    read_merged,
)
from depot_risk_assessment.settings import OUTPUT_PATH, UNRESOLVED_ETF_TYPE

DATA_PATH = os.environ.get("DEPOT_MERGED_PATH", str(OUTPUT_PATH))


@st.cache_data
def load_data(path: str, mtime: float) -> pd.DataFrame:  # mtime busts the cache when the pipeline reruns
    return read_merged(path)


def _euro(value: float, decimals: int = 0) -> str:
    return f"{'-' if round(value, decimals) < 0 else ''}€{abs(value):,.{decimals}f}"


def _percent(value: float) -> str:
    return "n/a" if pd.isna(value) else f"{value:.1f} %"


def _shorten(name: str, length: int = 40) -> str:
    return name if len(name) <= length else f"{name[: length - 1]}…"


def bar_chart(data: pd.DataFrame, label: str, unit: str) -> go.Figure:
    """Horizontal bars in the order of `data`, first on top, labelled in the chosen unit."""
    column = "Share" if unit == "%" else "Wert"
    text = data[column].map(_percent if unit == "%" else _euro)
    # The hover has the full name; the axis may show a shortened one.
    hover = [
        f"{name}: {_euro(wert)} · {_percent(share)}"
        for name, wert, share in zip(data[label], data["Wert"], data["Share"], strict=True)
    ]
    figure = px.bar(data, x=column, y=label, orientation="h")
    figure.update_traces(
        text=text,
        textposition="outside",
        cliponaxis=False,
        customdata=hover,
        hovertemplate="%{customdata}<extra></extra>",
    )
    # Room beyond the bar ends for the labels, on the left only if there are negative values.
    low, high = min(data[column].min(), 0), max(data[column].max(), 0)
    room = 0.15 * (high - low)
    figure.update_xaxes(range=[low - room if low < 0 else 0, high + room], title=None, showticklabels=False)
    # Shortened as tick texts only: the categories stay the full names, so two bars are never merged.
    names = data[label].tolist()
    figure.update_yaxes(
        type="category", autorange="reversed", title=None, tickvals=names, ticktext=[_shorten(name) for name in names]
    )
    figure.update_layout(height=60 + 30 * len(data), margin={"t": 10, "b": 10}, bargap=0.3)
    return figure


st.set_page_config(page_title="Depot Risk Assessment", layout="wide")
st.title("Depot Risk Assessment")

if not os.path.exists(DATA_PATH):
    st.error(f"Data file not found at `{DATA_PATH}`. Run the pipeline first: `depot-risk run`")
    st.stop()

mtime = os.path.getmtime(DATA_PATH)
df = load_data(DATA_PATH, mtime)
st.caption(f"Data: `{DATA_PATH}` · generated {datetime.datetime.fromtimestamp(mtime):%d.%m.%Y %H:%M}")

unresolved = df[df["Type"] == UNRESOLVED_ETF_TYPE]
if len(unresolved) > 0:
    st.warning(
        f"{len(unresolved)} ETF(s) are shown as single positions because they have no entry in "
        f"`ticker_config.py`: {', '.join(unresolved['Name'])}"
    )


def _filter(column: str) -> list[str]:
    options = sorted(df[column].unique().tolist())
    return st.multiselect(column, options=options, default=options)


with st.sidebar:
    st.header("Filter")
    selection = filter_positions(df, types=_filter("Type"), sectors=_filter("Sektor"), countries=_filter("Standort"))

# The controls are drawn before the check for an empty selection: after st.stop() Streamlit keeps the state of
# widgets it did not draw, while the browser starts them again with their defaults.
chosen_unit = st.radio("Unit of the bar charts", ["%", "€"], horizontal=True)
st.caption("Shares refer to the current selection.")
top = st.number_input("Number of top positions", min_value=1, max_value=50, value=10, step=1)

if selection.empty:
    st.info("No positions match the filter. Select at least one Type, Sektor and Standort in the sidebar.")
    st.stop()

positions = consolidated_positions(selection)
total = positions["Wert"].sum()
unit = chosen_unit if total > 0 else "€"
if total <= 0:
    st.caption("The charts show euros: shares are not defined without a positive total.")

col1, col2, col3 = st.columns(3)
col1.metric(label="Total Wert", value=_euro(total, 2))
col2.metric(label="Positions", value=f"{len(positions):,}")
col3.metric(label="Largest single position", value=_percent(positions["Share"].max()))

st.subheader("Top positions")
st.plotly_chart(bar_chart(positions.head(top), "Name", unit))

for column in ["Type", "Sektor", "Standort"]:
    st.subheader(column)
    st.plotly_chart(bar_chart(breakdown(selection, column), column, unit), key=column)

st.subheader("All positions")
st.dataframe(
    positions,
    hide_index=True,
    column_config={
        "Wert": st.column_config.NumberColumn("Wert (€)", format="%.2f"),
        "Share": st.column_config.NumberColumn("Share (%)", format="%.2f"),
    },
)
st.download_button("Download CSV", positions_csv(positions), file_name="positions.csv", mime="text/csv")
