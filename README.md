# Sentinel.AI — Stack de Produção

Implementação completa da arquitetura visionária do Sentinel.AI com Kafka, Spark, Redis, MinIO, Airflow e Metabase. Roda em Docker Compose como ambiente de demonstração local.

## Pré-requisitos

- Windows 10/11 com WSL2 (Ubuntu 22.04+)
- Docker Desktop com integração WSL2 habilitada
- RAM livre no WSL: mínimo 16 GB
- Espaço em disco: mínimo 30 GB

## Início rápido (WSL2)

```bash
cp .env.example .env
# Edite .env com sua GEMINI_API_KEY

chmod +x sql/00_criar_bases.sh
docker compose up -d
docker compose ps   # aguardar todos healthy

# Criar tópico Kafka
docker exec sentinel_kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --topic raw-messages --partitions 6 --replication-factor 1

# Criar buckets MinIO
python scripts/criar_buckets_minio.py

# Verificar schema no Postgres
docker exec -it sentinel_postgres psql -U sentinel -d sentinel_ai -c "\dt"

# Gerar tráfego de teste
python scripts/simulador_carga.py --taxa 10 --duracao 60
```

## Portas

| Serviço | Porta |
|---|---|
| Kafka | 9092 |
| Redis | 6379 |
| Postgres | 5432 |
| MinIO API | 9000 |
| MinIO Console | 9001 |
| Spark UI | 8081 |
| Airflow | 8080 |
| FastAPI | 8000 |
| Metabase | 3000 |

## Documentação

- `docs/IMPLEMENTACAO_EXECUTAVEL.md` — plano de implementação completo
- `docs/ARQUITETURA_VISIONARIA.md` — especificação técnica e justificativas
