# Домашние задания по инженерии данных (НИУ ВШЭ)

| Работа | Каталог | Краткое описание |
|---|---|---|
| ДЗ1 | [`hw-1/`](hw-1) | ETL-пайплайн `DummyJSON /products → PostgreSQL`: Jupyter Notebook, pandas + requests + psycopg2, Docker Compose, загрузка 194 товаров через `ON CONFLICT (id) DO UPDATE` |
| ДЗ2 | [`hw_2/`](hw_2) | Оркестрация в Apache Airflow: слои STG/DDS, инкрементальная загрузка по ключу и хешу, dbt-модели, SCD2-история клиентов, проверки качества и повторяемый запуск |
| ДЗ3 | [`hw_3/`](hw_3) | Аналитическая витрина PostgreSQL и Streamlit-дашборд по заказам из ДЗ2 |

## ДЗ2 — быстрый старт

```bash
cd hw_2
cp .env.example .env
docker compose up -d --build
python scripts/demo.py          # 6 запусков DAG + evidence в hw_2/evidence/
```

Подробное описание слоёв, способа загрузки, проверок качества и SCD2 —
в [hw_2/README.md](hw_2/README.md).
