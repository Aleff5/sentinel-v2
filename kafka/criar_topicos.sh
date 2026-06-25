#!/bin/bash
# Cria o tópico raw-messages conforme a Seção 5.1 (6 partições, fator de replicação 1)
set -e

BOOTSTRAP="localhost:9092"
TOPICO="raw-messages"
PARTICOES=6
REPLICACAO=1
RETENCAO_MS=604800000  # 7 dias

kafka-topics --bootstrap-server "$BOOTSTRAP" \
  --create \
  --if-not-exists \
  --topic "$TOPICO" \
  --partitions "$PARTICOES" \
  --replication-factor "$REPLICACAO" \
  --config retention.ms="$RETENCAO_MS"

echo "Tópico '$TOPICO' criado (ou já existia)."
kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPICO"
