"""
Implementa a Secao 1.4 (fonte de contexto), passos 3, 5 e 6:
  - Passo 3: scan inicial quando mensagens_observadas cruza TREINO_THRESHOLD
  - Passo 5: atualizacao periodica do perfil com amostra recente
  - Passo 6: incorpora feedback humano no proximo ciclo de atualizacao
Roda como job batch agendado pelo Airflow (dag_atualizar_perfil_servidor).
"""
import os
import json
import sys
from datetime import datetime, timezone

from sqlalchemy import create_engine, text

sys.path.append("/opt/airflow/spark_jobs")
from shared.contexto import invalidar_cache_servidor

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://spark_jobs:troque_esta_senha_em_producao@postgres/sentinel_ai"
)
TREINO_THRESHOLD = int(os.getenv("TREINO_THRESHOLD", 50))
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
AMOSTRA_MAX = 100  # Secao 1.4, passo 3: amostra de ate 100 mensagens


def _get_engine():
    return create_engine(DATABASE_URL)


def buscar_servidores_ativos(conn) -> list[dict]:
    """Retorna todos os server_ids distintos que ja enviaram mensagens."""
    rows = conn.execute(
        text("""
            SELECT server_id, COUNT(*) AS total
            FROM bronze_eventos
            GROUP BY server_id
        """)
    ).mappings().all()
    return [dict(r) for r in rows]


def buscar_perfil_existente(conn, server_id: str) -> dict | None:
    """Retorna o perfil atual do servidor, ou None se ainda nao existir."""
    row = conn.execute(
        text("SELECT * FROM ai_server_context WHERE server_id = :sid"),
        {"sid": server_id}
    ).mappings().first()
    return dict(row) if row else None


def buscar_amostra_mensagens(conn, server_id: str, limite: int = AMOSTRA_MAX) -> list[str]:
    """Busca uma amostra das mensagens mais recentes do servidor."""
    rows = conn.execute(
        text("""
            SELECT texto FROM bronze_eventos
            WHERE server_id = :sid
            ORDER BY criado_em DESC
            LIMIT :lim
        """),
        {"sid": server_id, "lim": limite}
    ).fetchall()
    return [r[0] for r in rows]


def buscar_feedback_pendente(conn, server_id: str) -> list[dict]:
    """
    Passo 6 (Secao 1.4): busca feedbacks humanos do servidor que devem
    influenciar o proximo ciclo de atualizacao do perfil.
    """
    rows = conn.execute(
        text("""
            SELECT fh.decisao_original, fh.decisao_revisada, fh.comentario,
                   be.texto, be.categoria
            FROM feedback_humano fh
            JOIN bronze_eventos be ON be.id = fh.bronze_evento_id
            WHERE be.server_id = :sid
            ORDER BY fh.criado_em DESC
            LIMIT 20
        """),
        {"sid": server_id}
    ).mappings().all()
    return [dict(r) for r in rows]


def montar_prompt_extracao(mensagens: list[str], feedback: list[dict]) -> str:
    """
    Monta o prompt para a LLM gerar o perfil do servidor.
    A LLM nao classifica mensagem por mensagem — ela resume o comportamento
    do grupo como um todo (Secao 1.4, passo 3).
    """
    amostra_texto = "\n".join(f"- {m}" for m in mensagens[:AMOSTRA_MAX])

    feedback_texto = ""
    if feedback:
        itens = []
        for f in feedback:
            itens.append(
                f"  Texto: \"{f['texto']}\" | Decisao original: {f['decisao_original']} "
                f"| Revisada por moderador: {f['decisao_revisada']}"
            )
        feedback_texto = "\nFEEDBACK DE MODERADORES (use para calibrar o perfil):\n" + "\n".join(itens)

    return f"""Você é um analista de comunidades online. Analise as mensagens abaixo de um grupo de chat
e gere um perfil estatístico do comportamento do grupo.

NAO classifique mensagem por mensagem. Resuma o comportamento DO GRUPO COMO UM TODO.
{feedback_texto}

AMOSTRA DE MENSAGENS DO GRUPO:
{amostra_texto}

Responda APENAS em JSON, sem nenhum texto antes ou depois, no formato exato:
{{
  "toxicity_level": <float 0.0 a 1.0, nivel geral de toxicidade do grupo>,
  "vocab_map": {{
    "<termo ou expressao frequente>": <peso float 0.0-1.0 de quao suspeito e NESTE grupo>
  }},
  "conflict_patterns": ["<padrao textual curto que indica inicio de conflito NESTE grupo>"],
  "metadata": {{"tom_geral": "<descricao curta do tom geral do grupo>"}}
}}"""


def extrair_perfil_via_llm(prompt: str) -> dict:
    """Chama o Gemini para gerar o perfil estatístico do servidor."""
    from google import genai

    client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))
    try:
        resposta = client.models.generate_content(model=GEMINI_MODEL, contents=prompt)
        texto = resposta.text.strip()
        if texto.startswith("```"):
            texto = texto.strip("`").replace("json", "", 1).strip()
        return json.loads(texto)
    except Exception as e:
        print(f"ERRO ao extrair perfil via LLM: {e}")
        return {
            "toxicity_level": 0.0,
            "vocab_map": {},
            "conflict_patterns": [],
            "metadata": {"tom_geral": f"erro na extracao: {str(e)}"},
        }


def salvar_perfil(conn, server_id: str, perfil: dict, total_mensagens: int):
    """
    Passo 4 (Secao 1.4): grava o perfil no Postgres.
    Usa UPSERT para cobrir tanto criacao inicial quanto atualizacao periodica.
    """
    conn.execute(
        text("""
            INSERT INTO ai_server_context
                (server_id, em_modo_treino, mensagens_observadas, toxicity_level,
                 vocab_map, conflict_patterns, metadata, atualizado_em)
            VALUES
                (:server_id, FALSE, :mensagens_observadas, :toxicity_level,
                 :vocab_map, :conflict_patterns, :metadata, now())
            ON CONFLICT (server_id) DO UPDATE SET
                em_modo_treino       = FALSE,
                mensagens_observadas = :mensagens_observadas,
                toxicity_level       = :toxicity_level,
                vocab_map            = :vocab_map,
                conflict_patterns    = :conflict_patterns,
                metadata             = :metadata,
                atualizado_em        = now()
        """),
        {
            "server_id": server_id,
            "mensagens_observadas": total_mensagens,
            "toxicity_level": perfil.get("toxicity_level", 0.0),
            "vocab_map": json.dumps(perfil.get("vocab_map", {}), ensure_ascii=False),
            "conflict_patterns": json.dumps(perfil.get("conflict_patterns", []), ensure_ascii=False),
            "metadata": json.dumps(perfil.get("metadata", {}), ensure_ascii=False),
        }
    )
    conn.commit()


def marcar_modo_treino(conn, server_id: str):
    """
    Passo 2 (Secao 1.4): cria registro de servidor novo em modo treino,
    sem acionar acao de moderacao real.
    """
    conn.execute(
        text("""
            INSERT INTO ai_server_context (server_id, em_modo_treino, mensagens_observadas)
            VALUES (:sid, TRUE, 0)
            ON CONFLICT (server_id) DO NOTHING
        """),
        {"sid": server_id}
    )
    conn.commit()


def main():
    engine = _get_engine()

    with engine.connect() as conn:
        servidores = buscar_servidores_ativos(conn)

    print(f"Servidores encontrados: {len(servidores)}")

    for srv in servidores:
        server_id = srv["server_id"]
        total = srv["total"]
        print(f"\nProcessando servidor '{server_id}' ({total} mensagens)...")

        with engine.connect() as conn:
            perfil_existente = buscar_perfil_existente(conn, server_id)

            # Passo 2: abaixo do threshold — so observa, nao modera
            if total < TREINO_THRESHOLD:
                print(f"  -> Abaixo do threshold ({TREINO_THRESHOLD}), mantendo modo treino.")
                marcar_modo_treino(conn, server_id)
                continue

            # Passos 3 e 5: acima do threshold — gerar ou atualizar perfil
            mensagens = buscar_amostra_mensagens(conn, server_id)
            feedback = buscar_feedback_pendente(conn, server_id)

        if not mensagens:
            print(f"  -> Sem mensagens para amostrar, pulando.")
            continue

        print(f"  -> Amostra de {len(mensagens)} mensagens coletada. Chamando LLM...")
        prompt = montar_prompt_extracao(mensagens, feedback)
        perfil = extrair_perfil_via_llm(prompt)

        with engine.connect() as conn:
            salvar_perfil(conn, server_id, perfil, total)

        # Passo 4: invalida o cache Redis para que o Fluxo 1 use o perfil novo
        invalidar_cache_servidor(server_id)
        print(f"  -> Perfil salvo e cache Redis invalidado para '{server_id}'.")

    print("\nJob de atualizacao de perfis concluido.")


if __name__ == "__main__":
    main()
