import os

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st


st.set_page_config(page_title="Заказы | Аналитическая витрина", page_icon="📊", layout="wide")


@st.cache_data(ttl=60)
def load_orders() -> pd.DataFrame:
    with psycopg2.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5432")),
        dbname=os.environ.get("DB_NAME", "dwh"),
        user=os.environ.get("DB_USER", "dwh"),
        password=os.environ["DB_PASSWORD"],
    ) as connection:
        return pd.read_sql_query(
            """
            select order_id, customer_id, order_date, order_month, status,
                   amount, currency, customer_city
            from dm.v_orders_analytics
            order by order_date, order_id
            """,
            connection,
        )


st.title("Аналитика заказов")
st.caption("Источник: dm.v_orders_analytics · одна строка на неудалённый заказ")

try:
    orders = load_orders()
except Exception as error:
    st.error(f"Не удалось прочитать витрину: {error}")
    st.stop()

if orders.empty:
    st.info("Витрина пока пуста. Сначала выполните пайплайн ДЗ2.")
    st.stop()

orders["order_date"] = pd.to_datetime(orders["order_date"], utc=True)
orders["order_month"] = pd.to_datetime(orders["order_month"])
orders["amount"] = pd.to_numeric(orders["amount"])

with st.sidebar:
    st.header("Фильтры")
    currencies = sorted(orders["currency"].dropna().unique().tolist())
    currency = st.selectbox("Валюта", currencies, index=currencies.index("RUB") if "RUB" in currencies else 0)
    statuses = sorted(orders["status"].dropna().unique().tolist())
    selected_statuses = st.multiselect("Статус заказа", statuses, default=statuses)
    min_date = orders["order_date"].min().date()
    max_date = orders["order_date"].max().date()
    date_range = st.date_input("Период заказа", value=(min_date, max_date), min_value=min_date, max_value=max_date)
    if st.button("Обновить данные"):
        load_orders.clear()
        st.rerun()

if isinstance(date_range, tuple) and len(date_range) == 2:
    date_from, date_to = date_range
else:
    date_from, date_to = min_date, max_date

filtered = orders[
    (orders["currency"] == currency)
    & (orders["status"].isin(selected_statuses))
    & (orders["order_date"].dt.date >= date_from)
    & (orders["order_date"].dt.date <= date_to)
].copy()

order_count = int(filtered["order_id"].nunique())
order_amount = float(filtered["amount"].sum())
average_order_value = order_amount / order_count if order_count else 0.0

metric1, metric2, metric3 = st.columns(3)
metric1.metric(f"Сумма заказов, {currency}", f"{order_amount:,.2f}")
metric2.metric("Количество заказов", f"{order_count:,}")
metric3.metric(f"Средний чек, {currency}", f"{average_order_value:,.2f}")
st.caption("Сумма заказов = сумма amount по выбранным неудалённым заказам; средний чек = сумма / число уникальных заказов.")

left, right = st.columns(2)
with left:
    monthly = filtered.groupby("order_month", as_index=False).agg(order_amount=("amount", "sum"), orders=("order_id", "nunique"))
    fig = px.line(monthly, x="order_month", y="order_amount", markers=True, title=f"Сумма заказов по месяцам · {currency}")
    fig.update_layout(xaxis_title="Месяц заказа", yaxis_title=f"Сумма заказов, {currency}")
    st.plotly_chart(fig, use_container_width=True)

with right:
    by_status = filtered.groupby("status", as_index=False).agg(order_amount=("amount", "sum"), orders=("order_id", "nunique"))
    fig = px.bar(by_status, x="status", y="order_amount", hover_data=["orders"], title=f"Сумма заказов по статусу · {currency}")
    fig.update_layout(xaxis_title="Статус заказа", yaxis_title=f"Сумма заказов, {currency}")
    st.plotly_chart(fig, use_container_width=True)

st.subheader("Заказы по городу и статусу")
city_status = (
    filtered.groupby(["customer_city", "status"], dropna=False, as_index=False)
    .agg(orders=("order_id", "nunique"), order_amount=("amount", "sum"))
    .sort_values(["order_amount", "orders"], ascending=False)
)
city_status["order_amount"] = city_status["order_amount"].round(2)
st.dataframe(city_status, use_container_width=True, hide_index=True)
st.caption(f"Строк в витрине после фильтров: {len(filtered)} · валюты не суммируются между собой.")
