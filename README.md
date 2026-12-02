# ShopBrasil — Airflow distribuído

Pipeline TaskFlow que coleta usuários, produtos e carrinhos da FakeStore API
em paralelo e armazena os registros no PostgreSQL. A análise existente de
preços por categoria continua sendo executada a partir dos produtos.

## Arquitetura e dados

```text
                         ┌─ capturar_usuarios ─┐
Agendamento / trigger ───┼─ capturar_produtos ──┼─> PostgreSQL
                         └─ capturar_carrinhos ─┘
                                  │
                      validar produtos e calcular
                      métricas por categoria
                                  │
                       snapshots e histórico
```

- O DAG `shopbrasil_precos_por_categoria` usa `@dag`, `@task` e `@task_group`.
  As chamadas das três tasks de captura são independentes, portanto podem
  executar em paralelo no CeleryExecutor.
- As tasks buscam `/users`, `/products` e `/carts`. Os registros completos são
  guardados como `JSONB` nas tabelas `api_users`, `api_products` e `api_carts`,
  identificados por `run_id` e ID da entidade. Reexecutar a mesma run atualiza
  os registros em vez de duplicá-los.
- Produtos também passam pela validação e análise preexistentes; os XComs
  carregam apenas contagens, identificadores e métricas pequenas, nunca os
  conjuntos completos de registros.
- O DAG agenda diariamente às 06:00, usa `America/Sao_Paulo` via Pendulum e
  `catchup=False`.
- O Airflow usa `CeleryExecutor`, Redis como broker e PostgreSQL como banco de
  metadados e destino analítico. Cada worker executa até duas tasks em paralelo
  por padrão.

## Inicialização

Requer Docker Engine e Docker Compose v2.

```bash
if [ ! -f .env ]; then cp .env.example .env; fi
docker compose up --build -d --scale airflow-worker=3
```

O serviço `airflow-worker` é escalável pelo Compose; o valor inicial em `.env`
é três. Se já existir um `.env`, ajuste nele `AIRFLOW_WORKERS`,
`AIRFLOW_WORKER_CONCURRENCY` e `CAPTURE_DELAY_SECONDS` conforme necessário.
O atraso padrão de 20 segundos por task de captura serve para simular carga;
use `CAPTURE_DELAY_SECONDS=0` fora da simulação. O serviço
`airflow-autoscaler` também inicia automaticamente com a stack.

- Airflow: <http://localhost:8080> — usuário `admin`, senha `admin`
- Flower: <http://localhost:5555> — aba **Workers** para verificar os workers
  Celery ativos; a interface e sua API ficam disponíveis somente na máquina
  local. Não altere o bind de `127.0.0.1` para `0.0.0.0` sem configurar
  autenticação e controles de acesso apropriados.
- PostgreSQL analítico: banco `shopbrasil`, usuário/senha `shopbrasil`
- O primeiro `airflow-init` migra o banco de metadados, cria o pool de análise
  e o usuário administrador.

## Exercício de workers

### 1. Três workers fixos

Para demonstrar a fase fixa, pause o autoscaler antes de ajustar a quantidade:

```bash
docker compose stop airflow-autoscaler
docker compose up -d --no-deps --scale airflow-worker=3 airflow-worker
docker compose ps airflow-worker
```

Confira também a aba **Workers** do Flower (`http://localhost:5555`) e capture
a tela mostrando os três workers conectados.

### 2. Parar e remover os containers de worker

O stop envia sinal de término e aguarda tasks ativas por até 30 minutos; só
depois os containers de worker são removidos. Redis e volumes permanecem:

```bash
docker compose stop --timeout 1800 airflow-worker
docker compose rm -f airflow-worker
```

### 3. Escala manual sem reiniciar os demais serviços

O mesmo serviço aceita qualquer quantidade de réplicas. Os comandos alteram
somente os workers:

```bash
docker compose up -d --no-deps --scale airflow-worker=5 airflow-worker
docker compose ps airflow-worker

# Com os demais serviços ainda ligados:
docker compose up -d --no-deps --scale airflow-worker=2 airflow-worker
docker compose ps airflow-worker
```

Reative o controlador depois da etapa manual:

```bash
docker compose start airflow-autoscaler
```

### 4. Autoscaling entre um e cinco workers

O serviço `airflow-autoscaler` inicia junto com `docker compose up`; não é
necessário executar um script separado ou ajustar réplicas manualmente durante
a operação. Ele consulta a cada 10 segundos as task instances `queued` e
`running` na tabela de metadados do Airflow. Estima a quantidade desejada como
`ceil((queued + running) / AIRFLOW_WORKER_CONCURRENCY)`, limitada ao intervalo
de 1 a 5, e aumenta imediatamente quando a demanda exige mais workers.

Para evitar interromper trabalho, ele só começa a reduzir depois de 60 segundos
sem tasks enfileiradas nem em execução; reduz uma réplica por vez. Durante uma
redução, o Celery recebe SIGTERM e encerra graciosamente; o Compose permite até
30 minutos para o término. O controlador também usa o Docker socket local para
escalar o serviço. Esse socket concede controle administrativo sobre o Docker
host: use a configuração somente em um ambiente local confiável.

### 5. Simular o pico com cinco execuções simultâneas

Com o serviço `airflow-autoscaler` ativo, dispare cinco execuções. Cada execução
cria três tasks de captura independentes, cada uma com atraso simulado de 20
segundos:

```bash
for i in 1 2 3 4 5; do
  docker compose exec -T airflow-scheduler airflow dags trigger \
    shopbrasil_precos_por_categoria \
    --run-id "blackfriday-simulacao-$i"
done
```

Observe a variação de réplicas e o término das tasks:

```bash
docker compose ps airflow-worker
docker compose logs -f airflow-worker
```

No Flower (`http://localhost:5555`), a aba **Workers** também mostra as
réplicas conectadas durante o pico e após a redução.

## Estrutura

```text
.
├── dags/
│   └── shopbrasil_pipeline.py
├── docker/
│   ├── autoscaler/
│   │   └── Dockerfile
│   └── init-shopbrasil-db.sql
├── scripts/
│   └── autoscaler.py
├── docker-compose.yaml
└── Dockerfile
```
