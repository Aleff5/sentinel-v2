PALAVRAS_SUSPEITAS_BASE = {
    "burro": 0.6, "idiota": 0.6, "incompetente": 0.6,
    "cala a boca": 0.5, "se ferrar": 0.7, "odeio": 0.4,
    "lixo": 0.5, "merda": 0.4, "inutil": 0.5,
}


def calcular_score_porteiro(texto: str, vocab_servidor: dict = None) -> float:
    """
    Score de suspeita (0.0-1.0), combinando vocabulario global com o
    vocab_map especifico do servidor (Secao 1.4) - isso torna o porteiro
    sensivel ao contexto, nao apenas generico.
    """
    texto_lower = texto.lower()
    score_max = 0.0
    vocab_combinado = dict(PALAVRAS_SUSPEITAS_BASE)
    if vocab_servidor:
        vocab_combinado.update(vocab_servidor)
    for termo, peso in vocab_combinado.items():
        if termo in texto_lower:
            score_max = max(score_max, peso)
    return round(score_max, 3)


def passa_pelo_porteiro(texto: str, vocab_servidor: dict = None, threshold: float = 0.3) -> tuple[bool, float]:
    score = calcular_score_porteiro(texto, vocab_servidor)
    return score >= threshold, score
