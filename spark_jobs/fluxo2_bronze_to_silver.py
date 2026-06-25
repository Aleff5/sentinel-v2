import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, hour

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://spark_jobs:troque_esta_senha_em_producao@postgres/sentinel_ai")
JDBC_URL = DATABASE_URL.replace("postgresql://", "jdbc:postgresql://")


def main():
    spark = SparkSession.builder.appName("SentinelAI-Fluxo2-BronzeToSilver").getOrCreate()

    df_bronze = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "(SELECT * FROM bronze_eventos WHERE processado_silver = FALSE) AS pendentes")
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    total_antes = df_bronze.count()
    if total_antes == 0:
        print("Nenhuma linha pendente no Bronze.")
        return

    # Camada de Qualidade da Silver (Secao 1.5): dedup, nulo critico, normalizacao.
    # NAO e decisao de moderacao - essa ja veio do Bronze.
    df_limpo = (
        df_bronze
        .dropDuplicates(["message_id"])
        .filter(col("user_id").isNotNull() & col("texto").isNotNull() & col("server_id").isNotNull())
        .filter(trim(col("texto")) != "")
        .withColumn("texto_normalizado", lower(trim(col("texto"))))
        .withColumn("hora_dia", hour(col("criado_em")))
        .select(
            "message_id", "server_id", "channel_id", "user_id", "texto_normalizado",
            "criado_em", "hora_dia", "score_toxicidade", "categoria", "acao"
        )
    )

    total_depois = df_limpo.count()
    if total_antes != total_depois:
        print(f"AVISO: {total_antes - total_depois} linhas descartadas na limpeza Silver")

    (
        df_limpo.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "silver_eventos")
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )

    ids_processados = [row.id for row in df_bronze.select("id").collect()]
    from sqlalchemy import create_engine, text
    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        conn.execute(
            text("UPDATE bronze_eventos SET processado_silver = TRUE WHERE id = ANY(:ids)"),
            {"ids": ids_processados}
        )
        conn.commit()

    print(f"Silver atualizada: {total_depois} linhas processadas.")


if __name__ == "__main__":
    main()
