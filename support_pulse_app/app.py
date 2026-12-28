import os
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title="SupportPulse Triage", layout="wide")
st.title("SupportPulse Lakehouse — Triage Queue")

cfg = Config()

DEFAULT_HTTP_PATH = "/sql/1.0/warehouses/4c4355424e081e4e"
warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID", "").strip()
derived_path = f"/sql/1.0/warehouses/{warehouse_id}" if warehouse_id else ""

HTTP_PATH = (
    os.getenv("DATABRICKS_HTTP_PATH") or derived_path or DEFAULT_HTTP_PATH
).strip()
TABLE_NAME = os.getenv("GOLD_TABLE", "workspace.support_pulse.gold_ticket_ai")

http_path = st.text_input(
    "SQL Warehouse HTTP Path",
    value=HTTP_PATH,
    placeholder="/sql/1.0/warehouses/xxxx",
).strip()
query_filter = st.text_input("Filter ticket_id or text", value="")


@st.cache_data(ttl=60)
def load_rows(path: str, table: str) -> pd.DataFrame:
    host = cfg.host.replace("https://", "").replace("http://", "")
    with sql.connect(
        server_hostname=host,
        http_path=path,
        credentials_provider=lambda: cfg.authenticate,
        _use_arrow_native_complex_types=False,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT ticket_id, priority, event_ts, body_redacted, draft_reply "
                f"FROM {table} ORDER BY event_ts DESC LIMIT 200"
            )
            return cur.fetchall_arrow().to_pandas()


if http_path:
    df = load_rows(http_path, TABLE_NAME)
    if query_filter:
        mask = (
            df["ticket_id"].str.contains(query_filter, case=False, na=False)
            | df["body_redacted"].str.contains(query_filter, case=False, na=False)
        )
        df = df[mask]
    st.metric("Tickets Shown", len(df))
    st.dataframe(df, use_container_width=True)
else:
    st.info("Enter your SQL Warehouse HTTP Path to query Gold Delta data.")
