import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, from_json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, FloatType

import sys
sys.path.append("/opt/airflow/spark_jobs")
from shared.contexto import buscar_contexto_servidor
from shared.porteiro import passa_pelo_porteiro
from shared.classificador import classificar_mensagem

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://spark_jobs:troque_esta_senha_em_producao@postgres/sentinel_ai")
PORTEIRO_THRESHOLD = float(os.getenv("PORTEIRO_THRESHOLD", 0.3))
LIMIAR_BAN = 0.85
LIMIAR_ALERTA = 0.50

SCHEMA_MENSAGEM = StructType([
    StructField("message_id", StringType()),
    StructField("server_id", StringType()),
    StructField("channel_id", StringType()),
    StructField("user_id", StringType()),
    StructField("texto", StringType()),
    StructField("criado_em", TimestampType()),
])


def decidir_acao_final(score: float, acao_sugerida: str) -> str:
    """
    Estagio 3 (Secao 1.3): politica de negocio local, NAO confia
    ciegamente na sugestao do LLM. Auditavel e determinística.
    """
    if score >= LIMIAR_BAN:
        return "ban"
    elif score >= LIMIAR_ALERTA:
        return "alerta"
    return "ignora"


def processar_mensagem(message_id, server_id, channel_id, user_id, texto, criado_em):
    """
    Executa a cascata completa de 3 estagios para uma mensagem.
    Retorna o dicionario completo a ser gravado no Bronze.
    """
    contexto = buscar_contexto_servidor(server_id, DATABASE_URL)
    vocab_servidor = contexto.get("vocab_map", {})

    passou, score_porteiro = passa_pelo_porteiro(texto, vocab_servidor, PORTEIRO_THRESHOLD)

    resultado = {
        "message_id": message_id, "server_id": server_id, "channel_id": channel_id,
        "user_id": user_id, "texto": texto, "criado_em": criado_em,
        "score_porteiro": score_porteiro, "passou_porteiro": passou,
        "score_toxicidade": None, "categoria": None, "acao": "nenhuma",
    }

    if not passou:
        return resultado

    # Em modo treino o servidor so observa — nao toma acao real (Secao 1.4, passo 2)
    if contexto.get("em_modo_treino", True):
        resultado["acao"] = "observando"
        return resultado

    classificacao = classificar_mensagem(texto, contexto)
    acao_final = decidir_acao_final(classificacao["score"], classificacao["acao"])

    resultado.update({
        "score_toxicidade": classificacao["score"],
        "categoria": classificacao["categoria"],
        "acao": acao_final,
    })
    return resultado


def gravar_no_bronze(df_batch, batch_id):
    """
    foreachBatch: para cada micro-batch do streaming, processa cada
    mensagem pela cascata e grava o resultado no Bronze via JDBC.
    """
    import pandas as pd
    from sqlalchemy import create_engine, text

    if df_batch.isEmpty():
        return

    linhas = df_batch.collect()
    resultados = [
        processar_mensagem(r.message_id, r.server_id, r.channel_id, r.user_id, r.texto, r.criado_em)
        for r in linhas
    ]

    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        for r in resultados:
            conn.execute(
                text("""
                    INSERT INTO bronze_eventos
                    (message_id, server_id, channel_id, user_id, texto, criado_em,
                     score_porteiro, passou_porteiro, score_toxicidade, categoria, acao)
                    VALUES
                    (:message_id, :server_id, :channel_id, :user_id, :texto, :criado_em,
                     :score_porteiro, :passou_porteiro, :score_toxicidade, :categoria, :acao)
                    ON CONFLICT (message_id) DO NOTHING
                """),
                r
            )
        conn.commit()


def main():
    spark = (
        SparkSession.builder
        .appName("SentinelAI-Fluxo1-Decisao")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )

    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "raw-messages")
        .option("startingOffsets", "latest")
        .load()
    )

    df_mensagens = (
        df_kafka
        .select(from_json(col("value").cast("string"), SCHEMA_MENSAGEM).alias("data"))
        .select("data.*")
    )

    query = (
        df_mensagens.writeStream
        .foreachBatch(gravar_no_bronze)
        .outputMode("append")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
