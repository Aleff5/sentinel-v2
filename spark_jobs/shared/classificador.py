import os
import json
from google import genai

GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")


def get_client():
    return genai.Client(api_key=os.getenv("GEMINI_API_KEY"))


def montar_prompt(texto: str, contexto: dict) -> str:
    """
    O contexto do servidor (Secao 1.4) e SEMPRE incluido no prompt - nunca
    classificar uma mensagem sem o perfil do grupo, ou o sistema perde seu
    diferencial (sensibilidade ao contexto).
    """
    return f"""Você é um classificador de moderação de chat. Analise a mensagem abaixo
considerando o CONTEXTO deste grupo especifico - a mesma frase pode ser
ofensiva em um grupo e corriqueira em outro.

CONTEXTO DO SERVIDOR:
- Nivel geral de toxicidade do grupo: {contexto.get('toxicity_level', 0.0)} (0=tranquilo, 1=muito hostil)
- Vocabulario comum deste grupo: {json.dumps(contexto.get('vocab_map', {}), ensure_ascii=False)}
- Padroes de conflito conhecidos: {json.dumps(contexto.get('conflict_patterns', []), ensure_ascii=False)}

MENSAGEM A CLASSIFICAR:
"{texto}"

Responda APENAS em JSON, sem nenhum texto antes ou depois, no formato:
{{"score": <numero de 0.0 a 1.0>, "categoria": "<ofensa_pessoal|discurso_odio|ameaca|brincadeira_comum|nenhuma>", "acao": "<ban|alerta|ignora>"}}"""


def classificar_mensagem(texto: str, contexto: dict) -> dict:
    """
    Em caso de falha (rate limit, indisponibilidade), retorna fallback
    seguro: nao decide nada automaticamente, sinaliza erro para o
    Estagio 3 (politica de decisao) tratar.
    """
    prompt = montar_prompt(texto, contexto)
    try:
        client = get_client()
        resposta = client.models.generate_content(model=GEMINI_MODEL, contents=prompt)
        texto_resposta = resposta.text.strip()
        if texto_resposta.startswith("```"):
            texto_resposta = texto_resposta.strip("`").replace("json", "", 1).strip()
        return json.loads(texto_resposta)
    except Exception as e:
        return {"score": 0.0, "categoria": "erro_classificacao", "acao": "ignora", "_erro": str(e)}
