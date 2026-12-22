import datetime
import os

import pandas as pd
import plotly.express as px
import streamlit as st

from depot_risk_assessment.settings import UNRESOLVED_ETF_TYPE

DATA_PATH = os.environ.get("DEPOT_MERGED_PATH", "./data/depot_merged.csv")
UNKNOWN = "Unbekannt"


@st.cache_data
def load_data(path: str, mtime: float) -> pd.DataFrame:  # mtime busts the cache when the pipeline reruns
    # str: a column that is empty in every row must not become a float column
    df = pd.read_csv(path, dtype={"Standort": str, "Sektor": str, "Type": str})
    # Rows without sector/country must stay visible, otherwise filters silently drop value from the totals.
    df[["Standort", "Sektor", "Type"]] = df[["Standort", "Sektor", "Type"]].fillna(UNKNOWN)
    return df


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


def _options(col: str) -> list[str]:
    return sorted(df[col].unique().tolist())


with st.sidebar:
    st.header("Filter")
    selected_type = st.multiselect("Type", options=_options("Type"), default=_options("Type"))
    selected_sektor = st.multiselect("Sektor", options=_options("Sektor"), default=_options("Sektor"))
    selected_standort = st.multiselect("Standort", options=_options("Standort"), default=_options("Standort"))

filtered_df = df[
    (df["Standort"].isin(selected_standort)) & (df["Sektor"].isin(selected_sektor)) & (df["Type"].isin(selected_type))
]

total_wert = filtered_df["Wert"].sum()
grouped_wert = filtered_df.groupby(["Name"]).agg({"Wert": "sum"}).reset_index()

col1, col2, col3 = st.columns(3)
col1.metric(label="Total Wert", value=f"€{total_wert:,.2f}")
col2.metric(label="Positions", value=f"{len(grouped_wert):,}")
top_share = grouped_wert["Wert"].max() / total_wert * 100 if total_wert > 0 else 0
col3.metric(label="Largest single position", value=f"{top_share:.1f} %")

type_pie_chart = px.pie(
    filtered_df,
    names="Type",
    values="Wert",
    title="Distribution by Type",
    hole=0.5,
    hover_data={"Wert": ":.2f"},
)
type_pie_chart.update_traces(hovertemplate="%{label}: %{value:.2f} (%{percent:.2%})")
type_pie_chart.update_layout(hoverlabel=dict(font_size=20))
st.plotly_chart(type_pie_chart)

col1, col2 = st.columns(2)
with col1:
    display_mode = st.selectbox("Select display mode:", ["Wert_Percentage", "Wert"])
with col2:
    num_top_names = st.number_input(
        "Select number of top names to display:",
        min_value=1,
        max_value=50,
        value=10,
        step=1,
    )

grouped_wert["Wert_Percentage"] = grouped_wert["Wert"] / total_wert * 100 if total_wert > 0 else 0
top_names_df = grouped_wert.nlargest(num_top_names, display_mode)
bar_chart = px.bar(
    top_names_df,
    x="Name",
    y=display_mode,
    title=f"Top {num_top_names} Names by {display_mode}",
)
bar_chart.update_layout(hoverlabel=dict(font_size=16))
st.plotly_chart(bar_chart)

col1, col2 = st.columns(2)

with col1:
    sector_pie_chart = px.pie(
        filtered_df,
        names="Sektor",
        values="Wert",
        title="Distribution by Sektor",
        hover_data={"Wert": ":.2f"},
    )
    sector_pie_chart.update_traces(hovertemplate="%{label}: %{value:.2f} (%{percent:.2%})")
    sector_pie_chart.update_layout(hoverlabel=dict(font_size=16))
    st.plotly_chart(sector_pie_chart)

with col2:
    standort_pie_chart = px.pie(
        filtered_df,
        names="Standort",
        values="Wert",
        title="Distribution by Standort",
        hover_data={"Wert": ":.2f"},
    )
    standort_pie_chart.update_traces(hovertemplate="%{label}: %{value:.2f} (%{percent:.2%})")
    standort_pie_chart.update_layout(hoverlabel=dict(font_size=16))
    st.plotly_chart(standort_pie_chart)
