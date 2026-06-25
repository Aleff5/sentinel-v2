import json
import redis
from sqlalchemy import create_engine, text

REDIS_HOST = "redis"
REDIS_PORT = 6379


def get_redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def buscar_contexto_servidor(server_id: str, database_url: str) -> dict:
    """
    Busca o perfil de contexto, priorizando o Redis (latencia de cache).
    Se nao estiver no Redis, busca no Postgres e popula o cache.
    Se nao existir em nenhum dos dois, retorna perfil neutro de modo treino.
    """
    r = get_redis_client()
    chave = f"server_profile:{server_id}"

    cache = r.get(chave)
    if cache:
        return json.loads(cache)

    engine = create_engine(database_url)
    with engine.connect() as conn:
        resultado = conn.execute(
            text("SELECT * FROM ai_server_context WHERE server_id = :sid"),
            {"sid": server_id}
        ).mappings().first()

    if resultado is None:
        return {
            "em_modo_treino": True,
            "mensagens_observadas": 0,
            "toxicity_level": 0.0,
            "vocab_map": {},
            "conflict_patterns": [],
        }

    perfil = dict(resultado)
    r.set(chave, json.dumps(perfil, default=str), ex=3600)
    return perfil


def invalidar_cache_servidor(server_id: str):
    """Chamar sempre que o perfil for atualizado no Postgres (job periodico)."""
    get_redis_client().delete(f"server_profile:{server_id}")
