# ShopBrasil — pipeline diário de preços

Pipeline de referência em Apache Airflow que coleta o catálogo da FakeStore API,
calcula métricas por categoria e grava snapshots idempotentes e histórico no
PostgreSQL.

## Arquitetura

```text
ingestao.buscar_produtos
        |
ingestao.validar_produtos
        |
analise.calcular_metricas_categoria [mapeada; pool ecommerce_pool: 2 slots]
        |
analise.consolidar_metricas
        |
gravar_metricas_postgres
```

- A DAG usa TaskFlow (`@dag`, `@task`, `@task_group`) e dependências inferidas
  pelas chamadas das funções.
- A execução está agendada para as 06:00 em `America/Sao_Paulo`, sem backfill.
- A busca tem quatro retries com backoff exponencial e callbacks de sucesso,
  retry e falha. O callback de falha registra um alerta simulado nos logs.
- Os produtos são validados e guardados temporariamente no PostgreSQL. O XCom
  leva apenas a referência/contagem, a lista de categorias e as métricas
  agregadas, evitando transportar o catálogo entre tasks.
- Categorias são descobertas a cada execução. Cada task mapeada consulta os
  produtos daquela categoria no PostgreSQL e calcula suas métricas, limitado
  pelo pool `ecommerce_pool`.
- `category_price_snapshot` tem chave primária por data e categoria; reprocessar
  uma data atualiza os valores, sem duplicar linhas.
- `category_price_history` guarda métricas por `run_id` e categoria. Reexecutar
  a mesma run atualiza seus registros, preservando a idempotência.
- As duas gravações são feitas na mesma transação PostgreSQL; os registros
  temporários da execução são removidos nessa transação.

## Executar localmente

Requer Docker Engine e Docker Compose v2.

```bash
cp .env.example .env
docker compose up --build
```

Após a inicialização:

- Airflow: <http://localhost:8080> — usuário `admin`, senha `admin`
- DAG: `shopbrasil_precos_por_categoria`
- PostgreSQL analítico: banco `shopbrasil`, usuário/senha `shopbrasil`

A DAG é
criada ativa pelo Compose. Para executá-la imediatamente, use **Trigger DAG** no
Airflow.

O schema das tabelas analíticas é criado na primeira gravação.

O pool de duas vagas é criado pelo serviço de inicialização do Airflow. O banco
`shopbrasil` também é criado na primeira inicialização do volume PostgreSQL.
Para reaplicar o script de inicialização do banco em um ambiente local já
inicializado, será necessário criar o banco/usuário manualmente ou recriar o
volume de desenvolvimento.

## Estrutura

```text
.
├── dags/
│   └── shopbrasil_pipeline.py
├── docker/
│   └── init-shopbrasil-db.sql
├── docker-compose.yaml
├── Dockerfile
└── README.md
```
