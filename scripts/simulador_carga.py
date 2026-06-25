"""
Simulador de carga — Seção 11, passo 12.
Produz mensagens no tópico Kafka raw-messages seguindo o schema da Seção 7.

Uso:
  python scripts/simulador_carga.py --taxa 10 --duracao 60
  python scripts/simulador_carga.py --taxa 100 --duracao 120 --kafka localhost:9092
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

SERVIDORES = ["sv_jogos", "sv_estudos", "sv_memes", "sv_esportes"]
CANAIS = ["geral", "off-topic", "moderacao", "nsfw"]

MENSAGENS_NORMAIS = [
    "alguém quer jogar mais tarde?",
    "boa noite galera",
    "que jogo vocês recomendam?",
    "hoje o dia foi pesado no trampo",
    "quem tá no servidor agora?",
    "vamos fazer call?",
    "esse meme é genial",
    "acabei de assistir o ep novo, incrível",
    "alguma dica de livro?",
    "valeu pela ajuda ontem!",
]

MENSAGENS_SUSPEITAS = [
    "você é um idiota completo",
    "isso é lixo, manda embora",
    "cala a boca seu incompetente",
    "odeio esse servidor cheio de burro",
    "vai se ferrar com essa ideia inútil",
    "que merda de time",
    "ban esse inútil logo",
]


def gerar_mensagem() -> dict:
    server_id = random.choice(SERVIDORES)
    eh_suspeita = random.random() < 0.08  # ~8% de tráfego suspeito
    texto = random.choice(MENSAGENS_SUSPEITAS if eh_suspeita else MENSAGENS_NORMAIS)

    return {
        "message_id": str(uuid.uuid4()),
        "server_id": server_id,
        "channel_id": f"{server_id}_{random.choice(CANAIS)}",
        "user_id": f"user_{random.randint(1000, 9999)}",
        "texto": texto,
        "criado_em": datetime.now(timezone.utc).isoformat(),
    }


def main():
    parser = argparse.ArgumentParser(description="Simulador de carga para o Sentinel.AI")
    parser.add_argument("--taxa", type=int, default=10, help="Mensagens por segundo (default: 10)")
    parser.add_argument("--duracao", type=int, default=60, help="Duração em segundos (default: 60)")
    parser.add_argument("--kafka", default="localhost:9092", help="Endereço do Kafka (default: localhost:9092)")
    parser.add_argument("--topico", default="raw-messages", help="Nome do tópico (default: raw-messages)")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=[args.kafka],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    intervalo = 1.0 / args.taxa
    total = args.taxa * args.duracao
    enviadas = 0

    print(f"Iniciando simulação: {args.taxa} msg/s por {args.duracao}s = {total} mensagens")
    print(f"Kafka: {args.kafka} | Tópico: {args.topico}\n")

    inicio = time.time()
    try:
        while enviadas < total:
            mensagem = gerar_mensagem()
            producer.send(args.topico, value=mensagem, key=mensagem["server_id"].encode())
            enviadas += 1

            if enviadas % 100 == 0:
                elapsed = time.time() - inicio
                print(f"  {enviadas}/{total} mensagens | {elapsed:.1f}s | {enviadas/elapsed:.1f} msg/s")

            time.sleep(intervalo)

    except KeyboardInterrupt:
        print("\nSimulação interrompida pelo usuário.")
    finally:
        producer.flush()
        producer.close()

    elapsed = time.time() - inicio
    print(f"\nConcluído: {enviadas} mensagens em {elapsed:.1f}s ({enviadas/elapsed:.1f} msg/s efetiva)")


if __name__ == "__main__":
    main()
