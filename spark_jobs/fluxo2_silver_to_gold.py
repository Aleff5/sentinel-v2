import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import count, avg, max as spark_max, sum as spark_sum, when, col

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://spark_jobs:troque_esta_senha_em_producao@postgres/sentinel_ai")
JDBC_URL = DATABASE_URL.replace("postgresql://", "jdbc:postgresql://")


def main():
    spark = SparkSession.builder.appName("SentinelAI-Fluxo2-SilverToGold").getOrCreate()

    df_silver = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "silver_eventos")
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    if df_silver.count() == 0:
        print("Silver vazia, nada para agregar.")
        return

    # Gold NAO decide nada - apenas resume o que o Fluxo 1 ja decidiu (Secao 1.5).
    df_gold = df_silver.groupBy("server_id").agg(
        count("message_id").alias("total_mensagens"),
        spark_sum(when(col("score_toxicidade").isNotNull(), 1).otherwise(0)).alias("total_analisadas"),
        spark_sum(when(col("acao") != "nenhuma", 1).otherwise(0)).alias("total_acoes"),
        avg("score_toxicidade").alias("toxicidade_media"),
        spark_max("criado_em").alias("ultima_acao_em"),
    )

    linhas = df_gold.collect()

    from sqlalchemy import create_engine, text
    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        for row in linhas:
            conn.execute(
                text("""
                    INSERT INTO gold_dashboard_metrics
                    (server_id, total_mensagens, total_analisadas, total_acoes,
                     toxicidade_media, ultima_acao_em, atualizado_em)
                    VALUES (:server_id, :total_mensagens, :total_analisadas, :total_acoes,
                            :toxicidade_media, :ultima_acao_em, now())
                    ON CONFLICT (server_id) DO UPDATE SET
                        total_mensagens = EXCLUDED.total_mensagens,
                        total_analisadas = EXCLUDED.total_analisadas,
                        total_acoes = EXCLUDED.total_acoes,
                        toxicidade_media = EXCLUDED.toxicidade_media,
                        ultima_acao_em = EXCLUDED.ultima_acao_em,
                        atualizado_em = now()
                """),
                row.asDict()
            )
        conn.commit()

    print(f"Gold atualizado para {len(linhas)} servidor(es).")


if __name__ == "__main__":
    main()
