import json
import logging
import math
import os
import time
from datetime import timedelta
from typing import Any

import pendulum
import requests
from airflow.decorators import dag, task, task_group
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.context import Context

BRASILIA = pendulum.timezone("America/Sao_Paulo")
API_BASE_URL = "https://fakestoreapi.com"
POSTGRES_CONN_ID = "shopbrasil_postgres"
STAGING_TABLE = "catalog_products_staging"
RAW_TABLES = {
    "users": "api_users",
    "products": "api_products",
    "carts": "api_carts",
}
CAPTURE_DELAY_SECONDS = float(os.getenv("CAPTURE_DELAY_SECONDS", "20"))
logger = logging.getLogger(__name__)

if CAPTURE_DELAY_SECONDS < 0:
    raise ValueError("CAPTURE_DELAY_SECONDS não pode ser negativo.")


def fetch_api_records(resource: str) -> list[dict[str, Any]]:
    response = requests.get(f"{API_BASE_URL}/{resource}", timeout=(5, 30))
    response.raise_for_status()
    records = response.json()
    if not isinstance(records, list) or not records:
        raise ValueError(f"A API não retornou uma lista válida para {resource}.")

    record_ids = set()
    for record in records:
        if not isinstance(record, dict):
            raise ValueError(f"Registro inválido em {resource}: {record!r}")
        record_id = record.get("id")
        if isinstance(record_id, bool) or not isinstance(record_id, int):
            raise ValueError(f"ID inválido em {resource}: {record_id!r}")
        if record_id in record_ids:
            raise ValueError(f"ID duplicado em {resource}: {record_id}")
        record_ids.add(record_id)
    return records


def persist_raw_records(
    resource: str, run_id: str, records: list[dict[str, Any]]
) -> None:
    table_name = RAW_TABLES[resource]
    connection = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    run_id TEXT NOT NULL,
                    record_id BIGINT NOT NULL,
                    payload JSONB NOT NULL,
                    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (run_id, record_id)
                )
                """
            )
            cursor.executemany(
                f"""
                INSERT INTO {table_name} (run_id, record_id, payload)
                VALUES (%s, %s, %s::jsonb)
                ON CONFLICT (run_id, record_id) DO UPDATE SET
                    payload = EXCLUDED.payload,
                    fetched_at = NOW()
                """,
                [
                    (run_id, record["id"], json.dumps(record))
                    for record in records
                ],
            )
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Falha ao armazenar dados brutos de %s.", resource)
        raise
    finally:
        connection.close()


def capture_raw_resource(resource: str) -> dict[str, Any]:
    if CAPTURE_DELAY_SECONDS:
        time.sleep(CAPTURE_DELAY_SECONDS)
    records = fetch_api_records(resource)
    run_id = get_current_context()["run_id"]
    persist_raw_records(resource, run_id, records)
    return {
        "run_id": run_id,
        "record_count": len(records),
        "table": RAW_TABLES[resource],
    }


def alert_on_failure(context: Context) -> None:
    task_instance = context["task_instance"]
    logger.error(
        "ALERTA SIMULADO: falha no pipeline %s, task %s, run %s. Erro: %s",
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
        context.get("exception"),
    )


def log_retry(context: Context) -> None:
    task_instance = context["task_instance"]
    logger.warning(
        "Retry da task %s do pipeline %s (tentativa %s).",
        task_instance.task_id,
        task_instance.dag_id,
        task_instance.try_number,
    )


def log_success(context: Context) -> None:
    task_instance = context["task_instance"]
    logger.info(
        "Task crítica %s do pipeline %s concluída com sucesso.",
        task_instance.task_id,
        task_instance.dag_id,
    )


@dag(
    dag_id="shopbrasil_precos_por_categoria",
    description="Coleta produtos e publica métricas diárias de preço por categoria.",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=BRASILIA),
    catchup=False,
    default_args={"owner": "time-dados"},
    tags=["shopbrasil", "pricing", "fakestore"],
)
def shopbrasil_pipeline():
    @task_group(group_id="ingestao")
    def ingestao():
        @task(task_id="capturar_usuarios", retries=3)
        def capturar_usuarios() -> dict[str, Any]:
            return capture_raw_resource("users")

        @task(task_id="capturar_carrinhos", retries=3)
        def capturar_carrinhos() -> dict[str, Any]:
            return capture_raw_resource("carts")

        @task(
            task_id="capturar_produtos",
            retries=4,
            retry_delay=timedelta(minutes=1),
            retry_exponential_backoff=True,
            max_retry_delay=timedelta(minutes=15),
            on_failure_callback=alert_on_failure,
            on_retry_callback=log_retry,
            on_success_callback=log_success,
        )
        def buscar_produtos() -> dict[str, Any]:
            try:
                if CAPTURE_DELAY_SECONDS:
                    time.sleep(CAPTURE_DELAY_SECONDS)
                products = fetch_api_records("products")

                normalized = []
                for product in products:
                    price = product.get("price")
                    if (
                        not isinstance(product.get("title"), str)
                        or not product["title"].strip()
                        or not isinstance(product.get("category"), str)
                        or not product["category"].strip()
                        or isinstance(price, bool)
                        or not isinstance(price, (int, float))
                        or not math.isfinite(price)
                    ):
                        raise ValueError(f"Produto com schema inválido: {product!r}")
                    normalized.append(
                        {
                            "id": product["id"],
                            "title": product["title"].strip(),
                            "price": float(price),
                            "category": product["category"].strip(),
                        }
                    )

                if not normalized:
                    raise ValueError("A API retornou um catálogo vazio.")

                run_id = get_current_context()["run_id"]
                persist_raw_records("products", run_id, products)
                connection = PostgresHook(
                    postgres_conn_id=POSTGRES_CONN_ID
                ).get_conn()
                try:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            f"""
                            CREATE TABLE IF NOT EXISTS {STAGING_TABLE} (
                                run_id TEXT NOT NULL,
                                product_id BIGINT NOT NULL,
                                title TEXT NOT NULL,
                                price NUMERIC(12, 2) NOT NULL,
                                category TEXT NOT NULL,
                                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                                PRIMARY KEY (run_id, product_id)
                            )
                            """
                        )
                        cursor.execute(
                            f"DELETE FROM {STAGING_TABLE} WHERE created_at < NOW() - INTERVAL '7 days'"
                        )
                        cursor.execute(
                            f"DELETE FROM {STAGING_TABLE} WHERE run_id = %s",
                            (run_id,),
                        )
                        cursor.executemany(
                            f"""
                            INSERT INTO {STAGING_TABLE}
                                (run_id, product_id, title, price, category)
                            VALUES (%s, %s, %s, %s, %s)
                            """,
                            [
                                (
                                    run_id,
                                    product["id"],
                                    product["title"],
                                    product["price"],
                                    product["category"],
                                )
                                for product in normalized
                            ],
                        )
                    connection.commit()
                except Exception:
                    connection.rollback()
                    logger.exception("Falha ao armazenar os produtos temporariamente.")
                    raise
                finally:
                    connection.close()

                return {"run_id": run_id, "product_count": len(normalized)}
            except (requests.RequestException, ValueError, KeyError, TypeError):
                logger.exception("Não foi possível buscar os produtos da FakeStore API.")
                raise

        @task(task_id="validar_produtos")
        def validar_produtos(fetch_result: dict[str, Any]) -> list[str]:
            connection = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        f"""
                        SELECT
                            COUNT(*),
                            COUNT(*) FILTER (
                                WHERE BTRIM(title) = ''
                                   OR BTRIM(category) = ''
                                   OR price < 0
                            ),
                            ARRAY_AGG(DISTINCT category ORDER BY category)
                        FROM {STAGING_TABLE}
                        WHERE run_id = %s
                        """,
                        (fetch_result["run_id"],),
                    )
                    product_count, invalid_count, categories = cursor.fetchone()
            finally:
                connection.close()

            if product_count != fetch_result["product_count"] or invalid_count:
                raise ValueError(
                    "Os produtos armazenados não passaram pela validação do schema."
                )
            if not categories:
                raise ValueError("Nenhuma categoria foi encontrada no catálogo.")
            return categories

        capturar_usuarios()
        capturar_carrinhos()
        return validar_produtos(buscar_produtos())

    @task_group(group_id="analise")
    def analise(categories: list[str]):
        @task(task_id="calcular_metricas_categoria", pool="ecommerce_pool")
        def calcular_metricas_categoria(category: str) -> dict[str, Any]:
            run_id = get_current_context()["run_id"]
            connection = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        f"""
                        SELECT
                            ROUND(AVG(price), 2),
                            ROUND(MIN(price), 2),
                            ROUND(MAX(price), 2),
                            COUNT(*)
                        FROM {STAGING_TABLE}
                        WHERE run_id = %s AND category = %s
                        """,
                        (run_id, category),
                    )
                    average_price, minimum_price, maximum_price, product_count = (
                        cursor.fetchone()
                    )
            finally:
                connection.close()

            if not product_count:
                raise ValueError(f"Nenhum produto encontrado para {category!r}.")
            return {
                "category": category,
                "average_price": float(average_price),
                "minimum_price": float(minimum_price),
                "maximum_price": float(maximum_price),
                "product_count": product_count,
            }

        @task(task_id="consolidar_metricas")
        def consolidar_metricas(
            mapped_metrics: list[dict[str, Any]],
        ) -> list[dict[str, Any]]:
            return list(mapped_metrics)

        mapped_metrics = calcular_metricas_categoria.expand(category=categories)
        return consolidar_metricas(mapped_metrics)

    @task(task_id="gravar_metricas_postgres")
    def gravar_metricas_postgres(metrics: list[dict[str, Any]]) -> None:
        context = get_current_context()
        execution_time = context["data_interval_end"]
        snapshot_date = execution_time.in_timezone(BRASILIA).date()
        run_id = context["run_id"]

        snapshot_sql = """
            INSERT INTO category_price_snapshot (
                snapshot_date, category, average_price, minimum_price,
                maximum_price, product_count
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (snapshot_date, category) DO UPDATE SET
                average_price = EXCLUDED.average_price,
                minimum_price = EXCLUDED.minimum_price,
                maximum_price = EXCLUDED.maximum_price,
                product_count = EXCLUDED.product_count,
                updated_at = NOW()
        """
        history_sql = """
            INSERT INTO category_price_history (
                run_id, execution_time, category, average_price, minimum_price,
                maximum_price, product_count
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, category) DO UPDATE SET
                execution_time = EXCLUDED.execution_time,
                average_price = EXCLUDED.average_price,
                minimum_price = EXCLUDED.minimum_price,
                maximum_price = EXCLUDED.maximum_price,
                product_count = EXCLUDED.product_count
        """

        snapshot_rows = [
            (
                snapshot_date,
                metric["category"],
                metric["average_price"],
                metric["minimum_price"],
                metric["maximum_price"],
                metric["product_count"],
            )
            for metric in metrics
        ]
        history_rows = [
            (
                run_id,
                execution_time,
                metric["category"],
                metric["average_price"],
                metric["minimum_price"],
                metric["maximum_price"],
                metric["product_count"],
            )
            for metric in metrics
        ]

        connection = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS category_price_snapshot (
                        snapshot_date DATE NOT NULL,
                        category TEXT NOT NULL,
                        average_price NUMERIC(12, 2) NOT NULL,
                        minimum_price NUMERIC(12, 2) NOT NULL,
                        maximum_price NUMERIC(12, 2) NOT NULL,
                        product_count INTEGER NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (snapshot_date, category)
                    )
                    """
                )
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS category_price_history (
                        run_id TEXT NOT NULL,
                        execution_time TIMESTAMPTZ NOT NULL,
                        category TEXT NOT NULL,
                        average_price NUMERIC(12, 2) NOT NULL,
                        minimum_price NUMERIC(12, 2) NOT NULL,
                        maximum_price NUMERIC(12, 2) NOT NULL,
                        product_count INTEGER NOT NULL,
                        captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (run_id, category)
                    )
                    """
                )
                if snapshot_rows:
                    cursor.executemany(snapshot_sql, snapshot_rows)
                    cursor.executemany(history_sql, history_rows)
                cursor.execute(
                    f"DELETE FROM {STAGING_TABLE} WHERE run_id = %s",
                    (run_id,),
                )
            connection.commit()
        except Exception:
            connection.rollback()
            logger.exception("Falha ao persistir métricas no PostgreSQL.")
            raise
        finally:
            connection.close()

        logger.info(
            "Persistidas %s categorias para %s (run_id=%s).",
            len(metrics),
            snapshot_date,
            run_id,
        )

    products = ingestao()
    metrics = analise(products)
    gravar_metricas_postgres(metrics)


shopbrasil_pipeline()
