"""
Sentinel.AI — API de Ação e Demo (Seção 5.7)

Dois modos de operação:
  - Modo Demo  : POST /mensagem  → processa diretamente (sem Kafka/Spark)
  - Modo Produção: POST /acao    → recebe decisão já tomada pelo Spark

Sem integração com Discord — ações são registradas no banco e logadas.
"""
import os
import sys
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

sys.path.insert(0, "/app")  # permite importar spark_jobs/shared/ via volume mount

from fastapi import FastAPI, BackgroundTasks, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO,
    format='{"time": "%(asctime)s", "level": "%(levelname)s", "msg": "%(message)s"}',
)
logger = logging.getLogger("sentinel.api")

app = FastAPI(title="Sentinel.AI — API Demo", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://sentinel:sentinel123@postgres/sentinel_ai")
PORTEIRO_THRESHOLD = float(os.getenv("PORTEIRO_THRESHOLD", 0.3))
LIMIAR_BAN = 0.85
LIMIAR_ALERTA = 0.50

_engine = None


def get_engine():
    global _engine
    if _engine is None:
        _engine = create_engine(DATABASE_URL, pool_pre_ping=True)
    return _engine


# Importa os módulos da cascata montados via volume (spark_jobs/shared/)
def _importar_cascade():
    from spark_jobs.shared.porteiro import passa_pelo_porteiro
    from spark_jobs.shared.classificador import classificar_mensagem
    from spark_jobs.shared.contexto import buscar_contexto_servidor
    return passa_pelo_porteiro, classificar_mensagem, buscar_contexto_servidor


# ──────────────────────────────────────────────
# Modelos
# ──────────────────────────────────────────────

class MensagemInput(BaseModel):
    server_id: str = Field(..., examples=["sv_jogos"])
    channel_id: str = Field(default="geral")
    user_id: str = Field(..., examples=["user_1234"])
    texto: str = Field(..., min_length=1, max_length=2000)
    message_id: Optional[str] = None


class DecisaoAcao(BaseModel):
    message_id: str
    server_id: str
    channel_id: str
    user_id: str
    acao: str = Field(..., pattern="^(ban|alerta|ignora|nenhuma|observando)$")
    score_toxicidade: Optional[float] = None
    categoria: Optional[str] = None


class FeedbackInput(BaseModel):
    bronze_evento_id: int
    moderador_id: str
    decisao_original: str
    decisao_revisada: str
    comentario: Optional[str] = None


class SimularInput(BaseModel):
    quantidade: int = Field(default=20, ge=1, le=200)
    servidor: str = Field(default="sv_jogos")
    proporcao_suspeitas: float = Field(default=0.3, ge=0.0, le=1.0)


# ──────────────────────────────────────────────
# Perfis demo pré-definidos para seed (Seção 1.4)
# ──────────────────────────────────────────────

PERFIS_DEMO = {
    "sv_jogos": {
        "toxicity_level": 0.3,
        "vocab_map": {"noob": 0.4, "bot": 0.3, "hack": 0.7, "burro": 0.5, "lixo": 0.4},
        "conflict_patterns": ["você é um noob", "vai se lascar", "cheat"],
        "metadata": {"tom_geral": "Grupo de jogadores competitivos, linguagem informal e às vezes agressiva"},
    },
    "sv_estudos": {
        "toxicity_level": 0.05,
        "vocab_map": {"errado": 0.2, "difícil": 0.1},
        "conflict_patterns": ["isso está completamente errado"],
        "metadata": {"tom_geral": "Grupo acadêmico, tom respeitoso e colaborativo"},
    },
    "sv_memes": {
        "toxicity_level": 0.4,
        "vocab_map": {"lixo": 0.3, "horroroso": 0.2, "idiota": 0.4, "palhaço": 0.3},
        "conflict_patterns": ["esse meme é péssimo", "isso não tem graça"],
        "metadata": {"tom_geral": "Grupo de humor, linguagem irônica e sarcástica comum"},
    },
    "sv_esportes": {
        "toxicity_level": 0.25,
        "vocab_map": {"perdedor": 0.5, "fraco": 0.4, "lixo": 0.6, "ladrão": 0.5},
        "conflict_patterns": ["time lixo", "árbitro ladrão", "que vergonha"],
        "metadata": {"tom_geral": "Grupo de torcedores, debates acalorados são comuns"},
    },
}

MENSAGENS_NORMAIS = [
    "alguém quer jogar mais tarde?",
    "boa noite galera",
    "que jogo vocês recomendam?",
    "hoje foi um dia pesado",
    "vamos fazer call?",
    "que meme incrível!",
    "qual a dica de estudo de vocês?",
    "acabei de assistir o ep novo, top demais",
    "valeu pela ajuda!",
    "bom dia pessoal",
    "alguém viu o jogo ontem?",
    "que golaço foi esse!",
    "acabei de comprar um novo setup",
    "tô pensando em mudar de jogo",
    "querem formar squad?",
]

MENSAGENS_SUSPEITAS = [
    "você é um idiota completo",
    "isso é lixo, manda embora",
    "cala a boca seu incompetente",
    "odeio esse servidor cheio de burro",
    "vai se ferrar com essa ideia inútil",
    "que merda de time",
    "ban esse inútil logo",
    "você não sabe nada mesmo",
    "sabia que você era um noob",
    "esse time é um lixo absoluto",
]


# ──────────────────────────────────────────────
# Lógica de negócio
# ──────────────────────────────────────────────

def decidir_acao_final(score: float) -> str:
    """Estágio 3 — política determinística, não depende da sugestão do LLM."""
    if score >= LIMIAR_BAN:
        return "ban"
    elif score >= LIMIAR_ALERTA:
        return "alerta"
    return "ignora"


def gravar_bronze(r: dict):
    with get_engine().connect() as conn:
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
            r,
        )
        # Atualiza contador de mensagens observadas no contexto do servidor
        conn.execute(
            text("""
                INSERT INTO ai_server_context (server_id, mensagens_observadas)
                VALUES (:sid, 1)
                ON CONFLICT (server_id) DO UPDATE SET
                    mensagens_observadas = ai_server_context.mensagens_observadas + 1
            """),
            {"sid": r["server_id"]},
        )
        conn.commit()


def registrar_execucao(job: str, status: str, erro: str = None):
    try:
        with get_engine().connect() as conn:
            conn.execute(
                text("""
                    INSERT INTO pipeline_execucoes (job_nome, status, registros_processados, erro_mensagem)
                    VALUES (:j, :s, 1, :e)
                """),
                {"j": job, "s": status, "e": erro},
            )
            conn.commit()
    except Exception:
        pass  # não deixar o registro de auditoria quebrar a resposta principal


# ──────────────────────────────────────────────
# Endpoints
# ──────────────────────────────────────────────

@app.get("/health")
def health():
    return {"status": "ok", "servico": "sentinel-fastapi-demo"}


@app.get("/status")
def status():
    """Verifica conectividade com Postgres e Redis."""
    resultado = {"postgres": "ok", "redis": "ok"}
    try:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:
        resultado["postgres"] = f"erro: {e}"

    try:
        import redis as redis_lib
        r = redis_lib.Redis(host="redis", port=6379)
        r.ping()
    except Exception as e:
        resultado["redis"] = f"erro: {e}"

    return resultado


@app.post("/mensagem")
def processar_mensagem_direto(msg: MensagemInput):
    """
    Modo Demo — processa uma mensagem diretamente pela cascata de 3 estágios
    sem Kafka/Spark. Resultado gravado em bronze_eventos.

    Retorna o detalhe de cada estágio para exibição no dashboard.
    """
    passa_pelo_porteiro, classificar_mensagem, buscar_contexto_servidor = _importar_cascade()

    message_id = msg.message_id or str(uuid.uuid4())
    criado_em = datetime.now(timezone.utc)

    # ── Estágio 1: Porteiro ──
    contexto = buscar_contexto_servidor(msg.server_id, DATABASE_URL)
    vocab_servidor = contexto.get("vocab_map", {})
    passou, score_porteiro = passa_pelo_porteiro(msg.texto, vocab_servidor, PORTEIRO_THRESHOLD)

    estagio1 = {
        "score": round(score_porteiro, 3),
        "passou": passou,
        "threshold": PORTEIRO_THRESHOLD,
    }

    estagio2 = None
    estagio3 = None
    acao_final = "nenhuma"

    if not passou:
        # Não passou do porteiro — descarta sem chamar LLM
        acao_final = "nenhuma"
    elif contexto.get("em_modo_treino", True):
        # Servidor em modo treino — observa sem moderar
        acao_final = "observando"
        estagio2 = {"modo_treino": True}
    else:
        # ── Estágio 2: Classificador LLM ──
        classificacao = classificar_mensagem(msg.texto, contexto)
        estagio2 = {
            "score": classificacao.get("score", 0.0),
            "categoria": classificacao.get("categoria"),
            "acao_sugerida_llm": classificacao.get("acao"),
            "erro": classificacao.get("_erro"),
        }

        # ── Estágio 3: Política de decisão determinística ──
        acao_final = decidir_acao_final(classificacao.get("score", 0.0))
        estagio3 = {
            "score_usado": classificacao.get("score", 0.0),
            "limiar_ban": LIMIAR_BAN,
            "limiar_alerta": LIMIAR_ALERTA,
            "acao_final": acao_final,
        }

    # Grava no Bronze (Fluxo 2 vai processar depois via Airflow)
    registro = {
        "message_id": message_id,
        "server_id": msg.server_id,
        "channel_id": msg.channel_id,
        "user_id": msg.user_id,
        "texto": msg.texto,
        "criado_em": criado_em,
        "score_porteiro": score_porteiro,
        "passou_porteiro": passou,
        "score_toxicidade": estagio2.get("score") if estagio2 and not estagio2.get("modo_treino") else None,
        "categoria": estagio2.get("categoria") if estagio2 and not estagio2.get("modo_treino") else None,
        "acao": acao_final,
    }
    gravar_bronze(registro)
    registrar_execucao("fastapi:processar_mensagem", "ok")

    logger.info(f"Mensagem processada | id={message_id} acao={acao_final} server={msg.server_id}")

    return {
        "message_id": message_id,
        "acao_final": acao_final,
        "estagio1_porteiro": estagio1,
        "estagio2_classificador": estagio2,
        "estagio3_decisao": estagio3,
        "em_modo_treino": contexto.get("em_modo_treino", True),
    }


@app.post("/simular")
def simular_carga(body: SimularInput, background_tasks: BackgroundTasks):
    """
    Envia N mensagens simuladas para o Kafka (caminho de produção com Spark).
    Requer o Spark job fluxo1_decisao.py rodando.
    """
    import random

    try:
        from kafka import KafkaProducer
    except ImportError:
        raise HTTPException(status_code=503, detail="kafka-python não instalado no container")

    def _produzir():
        try:
            producer = KafkaProducer(
                bootstrap_servers=["kafka:9092"],
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
            for _ in range(body.quantidade):
                eh_suspeita = random.random() < body.proporcao_suspeitas
                texto = random.choice(MENSAGENS_SUSPEITAS if eh_suspeita else MENSAGENS_NORMAIS)
                mensagem = {
                    "message_id": str(uuid.uuid4()),
                    "server_id": body.servidor,
                    "channel_id": f"{body.servidor}_geral",
                    "user_id": f"user_{random.randint(1000, 9999)}",
                    "texto": texto,
                    "criado_em": datetime.now(timezone.utc).isoformat(),
                }
                producer.send("raw-messages", value=mensagem, key=body.servidor.encode())
            producer.flush()
            producer.close()
            logger.info(f"Simulação Kafka: {body.quantidade} msgs → {body.servidor}")
        except Exception as e:
            logger.error(f"Erro na simulação Kafka: {e}")

    background_tasks.add_task(_produzir)
    return {
        "status": "enfileirado",
        "quantidade": body.quantidade,
        "servidor": body.servidor,
        "nota": "Requer Spark job fluxo1_decisao.py rodando para processar",
    }


@app.post("/acao")
def receber_acao_spark(decisao: DecisaoAcao, background_tasks: BackgroundTasks):
    """
    Caminho de produção: recebe a decisão já tomada pelo Spark e registra.
    Idempotente por message_id.
    """
    with get_engine().connect() as conn:
        row = conn.execute(
            text("SELECT acao FROM bronze_eventos WHERE message_id = :mid"),
            {"mid": decisao.message_id},
        ).first()

    if row and row[0] not in ("nenhuma", "observando"):
        return {"status": "ignorado_duplicata", "message_id": decisao.message_id}

    logger.info(f"Acao Spark recebida | msg={decisao.message_id} acao={decisao.acao}")
    background_tasks.add_task(
        registrar_execucao, f"spark:acao:{decisao.acao}", "ok"
    )
    return {
        "status": "registrado",
        "message_id": decisao.message_id,
        "acao": decisao.acao,
    }


@app.post("/feedback")
def registrar_feedback(body: FeedbackInput):
    """Moderador humano confirma ou reverte decisão automatizada (Seção 1.4, passo 6)."""
    with get_engine().connect() as conn:
        conn.execute(
            text("""
                INSERT INTO feedback_humano
                    (bronze_evento_id, moderador_id, decisao_original, decisao_revisada, comentario)
                VALUES (:bid, :mid, :orig, :rev, :com)
            """),
            {
                "bid": body.bronze_evento_id,
                "mid": body.moderador_id,
                "orig": body.decisao_original,
                "rev": body.decisao_revisada,
                "com": body.comentario,
            },
        )
        conn.commit()
    return {"status": "feedback_registrado", "bronze_evento_id": body.bronze_evento_id}


@app.get("/mensagens")
def listar_mensagens(limite: int = Query(default=100, le=500), server_id: str = Query(default=None)):
    """Retorna mensagens recentes do Bronze para o dashboard."""
    filtro = "WHERE server_id = :sid" if server_id else ""
    with get_engine().connect() as conn:
        rows = conn.execute(
            text(f"""
                SELECT message_id, server_id, user_id, texto, criado_em,
                       score_porteiro, passou_porteiro, score_toxicidade,
                       categoria, acao, recebido_em
                FROM bronze_eventos
                {filtro}
                ORDER BY recebido_em DESC
                LIMIT :lim
            """),
            {"sid": server_id, "lim": limite} if server_id else {"lim": limite},
        ).mappings().all()
    return [dict(r) for r in rows]


@app.get("/servidores")
def listar_servidores():
    """Retorna os perfis de contexto de todos os servidores."""
    with get_engine().connect() as conn:
        rows = conn.execute(
            text("SELECT * FROM ai_server_context ORDER BY atualizado_em DESC")
        ).mappings().all()
    return [dict(r) for r in rows]


@app.get("/metricas")
def metricas_gold():
    """Retorna as métricas Gold para o dashboard."""
    with get_engine().connect() as conn:
        rows = conn.execute(
            text("SELECT * FROM gold_dashboard_metrics ORDER BY total_mensagens DESC")
        ).mappings().all()
    return [dict(r) for r in rows]


@app.post("/admin/seed-contextos")
def seed_contextos():
    """
    Pré-popula os perfis de contexto dos servidores demo.
    Usar na apresentação para demonstrar moderação sensível ao contexto
    sem esperar o threshold de treino (Seção 1.4).
    """
    import json as _json
    with get_engine().connect() as conn:
        for server_id, perfil in PERFIS_DEMO.items():
            conn.execute(
                text("""
                    INSERT INTO ai_server_context
                        (server_id, em_modo_treino, mensagens_observadas, toxicity_level,
                         vocab_map, conflict_patterns, metadata)
                    VALUES
                        (:sid, FALSE, 100, :tox, :vocab, :patterns, :meta)
                    ON CONFLICT (server_id) DO UPDATE SET
                        em_modo_treino    = FALSE,
                        toxicity_level    = :tox,
                        vocab_map         = :vocab,
                        conflict_patterns = :patterns,
                        metadata          = :meta,
                        atualizado_em     = now()
                """),
                {
                    "sid": server_id,
                    "tox": perfil["toxicity_level"],
                    "vocab": _json.dumps(perfil["vocab_map"], ensure_ascii=False),
                    "patterns": _json.dumps(perfil["conflict_patterns"], ensure_ascii=False),
                    "meta": _json.dumps(perfil["metadata"], ensure_ascii=False),
                },
            )
        conn.commit()
    return {"status": "ok", "servidores_populados": list(PERFIS_DEMO.keys())}
