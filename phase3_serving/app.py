import os
from pathlib import Path

import pandas as pd
import streamlit as st

st.set_page_config(page_title="GlobalMart Electronics", layout="wide")


@st.cache_data(ttl=300)
def load(source):
    if source == "Cosmos DB":
        from phase3_serving.cosmos_load import connect, container
        with connect() as client:
            data = list(container(client).query_items(
                query="SELECT c.product_id,c.category,c.primary_metric,c.secondary_metric FROM c",
                enable_cross_partition_query=True))
        df = pd.DataFrame(data)
        if df.empty:
            raise ValueError("Cosmos DB has no product records")
        return df
    return pd.read_parquet(Path("data/derived/gold_parquet"))


st.title("GlobalMart | Consumer Electronics")
sources = ["Gold Parquet"]
if os.getenv("COSMOS_ENDPOINT") and os.getenv("COSMOS_KEY"):
    sources.insert(0, "Cosmos DB")
source = st.sidebar.radio("Data source", sources)
if st.sidebar.button("Refresh data"):
    load.clear()
try:
    df = load(source)
except Exception as exc:
    st.error(f"Unable to read data: {type(exc).__name__}. Check the source configuration.")
    st.stop()
selected = st.sidebar.multiselect("Category", sorted(df.category.unique()), default=sorted(df.category.unique()))
filtered = df[df.category.isin(selected)].copy()
if filtered.empty:
    st.info("No records match the selected categories.")
    st.stop()
if source == "Cosmos DB":
    products = filtered.groupby(["category", "product_id"], as_index=False).agg(
        secondary_metric=("secondary_metric", "mean"), primary_metric=("primary_metric", "mean"))
    rating_label = "Mean satisfaction of curated records"
else:
    products = filtered
    rating_label = "Mean satisfaction per product and category"
st.caption(f"{source} | {rating_label} | Price in source units")
a, b, c = st.columns(3)
a.metric("Products", products.product_id.nunique())
b.metric("Mean product satisfaction", f"{products.secondary_metric.mean():.2f} / 5")
c.metric("Categories", products.category.nunique())
st.subheader("Satisfaction distribution")
bands = pd.cut(products.secondary_metric, bins=[0, 1, 2, 3, 4, 5],
               labels=["1", ">1 to 2", ">2 to 3", ">3 to 4", ">4 to 5"], include_lowest=True)
st.bar_chart(bands.value_counts(sort=False), x_label="Mean satisfaction (1 to 5)", y_label="Product-category groups")
st.subheader("10 lowest-rated product groups")
st.dataframe(products.sort_values(["secondary_metric", "product_id"]).head(10).rename(columns={
    "product_id": "Product ID", "category": "Category", "secondary_metric": "Mean satisfaction (1 to 5)",
    "primary_metric": "Mean price (source units)"}), hide_index=True, use_container_width=True)
