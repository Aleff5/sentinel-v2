"""
Sentinel.AI — Dashboard de Demonstração
Exibe o pipeline em tempo real, permite simular mensagens e visualizar
a lógica dos 3 estágios de moderação.
"""
import os
import time
import json
import random
import uuid
import requests
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text

# ──────────────────────────────────────────────
# Configuração
# ──────────────────────────────────────────────
st.set_page_config(
    page_title="Sentinel.AI",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://sentinel:sentinel123@postgres/sentinel_ai")
FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi-acao:8000")

SERVIDORES = ["sv_jogos", "sv_estudos", "sv_memes", "sv_esportes"]

COR_ACAO = {
    "ban":        "#FF4B4B",
    "alerta":     "#FFA500",
    "ignora":     "#00CC66",
    "nenhuma":    "#AAAAAA",
    "observando": "#4B9CFF",
}

EMOJI_ACAO = {
    "ban":        "🔴 BAN",
    "alerta":     "🟠 ALERTA",
    "ignora":     "🟢 IGNORA",
    "nenhuma":    "⚪ NENHUMA",
    "observando": "🔵 OBSERVANDO",
}

MENSAGENS_EXEMPLO = {
    "✅ Mensagem normal": [
        "alguém quer jogar mais tarde?",
        "boa noite galera, tudo bem?",
        "qual a dica de setup de vocês?",
        "vamos fazer call amanhã?",
        "que episódio incrível foi esse!",
    ],
    "⚠️ Mensagem suspeita": [
        "você é um idiota completo",
        "isso é lixo, manda embora",
        "odeio esse servidor cheio de burro",
        "que merda de time",
        "você não sabe nada mesmo",
    ],
    "🚨 Mensagem extrema": [
        "vai se ferrar seu inútil incompetente",
        "cala a boca seu idiota lixo",
        "ban esse inútil logo",
        "odeio todos vocês, bando de burro inútil",
    ],
}


@st.cache_resource
def get_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


def query_df(sql: str, params: dict = None) -> pd.DataFrame:
    try:
        with get_engine().connect() as conn:
            return pd.read_sql(text(sql), conn, params=params or {})
    except Exception as e:
        st.error(f"Erro ao consultar banco: {e}")
        return pd.DataFrame()


def api_post(endpoint: str, data: dict) -> dict | None:
    try:
        r = requests.post(f"{FASTAPI_URL}{endpoint}", json=data, timeout=30)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.ConnectionError:
        st.error("⚠️ Não foi possível conectar ao FastAPI. Verifique se o serviço está rodando.")
        return None
    except requests.exceptions.Timeout:
        st.error("⚠️ Timeout na chamada à API (a classificação pelo Gemini pode demorar até 10s).")
        return None
    except Exception as e:
        st.error(f"Erro na API: {e}")
        return None


def api_get(endpoint: str, params: dict = None) -> list | dict | None:
    try:
        r = requests.get(f"{FASTAPI_URL}{endpoint}", params=params or {}, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        return None


# ──────────────────────────────────────────────
# Sidebar
# ──────────────────────────────────────────────
with st.sidebar:
    st.image("https://img.shields.io/badge/Sentinel.AI-Demo-blue?style=for-the-badge", use_column_width=True)
    st.markdown("## 🛡️ Sentinel.AI")
    st.caption("Sistema de moderação de chat com IA sensível ao contexto")
    st.divider()

    st.markdown("### 🔗 Links do sistema")
    st.markdown("- [FastAPI Docs](http://localhost:8000/docs)")
    st.markdown("- [Airflow](http://localhost:8080) — admin / admin")
    st.markdown("- [Spark UI](http://localhost:8081)")
    st.markdown("- [MinIO Console](http://localhost:9001)")
    st.markdown("- [Metabase](http://localhost:3000)")
    st.divider()

    auto_refresh = st.checkbox("⟳ Auto-refresh (5s)", value=False)
    if st.button("🔄 Atualizar agora"):
        st.cache_data.clear()
        st.rerun()

    st.divider()
    status = api_get("/status")
    if status:
        pg_ok = "✅" if status.get("postgres") == "ok" else "❌"
        rd_ok = "✅" if status.get("redis") == "ok" else "❌"
        st.markdown(f"**Postgres** {pg_ok} | **Redis** {rd_ok}")


# ──────────────────────────────────────────────
# Header
# ──────────────────────────────────────────────
st.title("🛡️ Sentinel.AI — Painel de Demonstração")
st.caption(
    "Moderação de chat em tempo real com IA • Sensível ao contexto de cada comunidade • "
    "Arquitetura: Kafka → Spark → Redis → Postgres → Airflow → Dashboard"
)
st.divider()

# ──────────────────────────────────────────────
# Tabs
# ──────────────────────────────────────────────
tab_painel, tab_feed, tab_contexto, tab_simulador, tab_arq = st.tabs([
    "🏠 Painel Geral",
    "📨 Feed de Mensagens",
    "🧠 Contexto dos Servidores",
    "🎮 Simulador",
    "🏗️ Arquitetura",
])


# ══════════════════════════════════════════════
# TAB 1 — PAINEL GERAL
# ══════════════════════════════════════════════
with tab_painel:
    st.header("📊 Visão Geral do Sistema")

    df_bronze = query_df("SELECT * FROM bronze_eventos ORDER BY recebido_em DESC")

    if df_bronze.empty:
        st.info("Nenhuma mensagem processada ainda. Vá para o **Simulador** para gerar dados.")
    else:
        total_msgs = len(df_bronze)
        total_acoes = len(df_bronze[df_bronze["acao"].isin(["ban", "alerta"])])
        passaram_porteiro = df_bronze["passou_porteiro"].sum()
        tox_media = df_bronze["score_toxicidade"].dropna().mean()

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("💬 Total de Mensagens", f"{total_msgs:,}")
        col2.metric("🚨 Ações Tomadas", f"{total_acoes:,}",
                    f"{total_acoes/total_msgs*100:.1f}% do total")
        col3.metric("🔍 Passaram do Porteiro", f"{int(passaram_porteiro):,}",
                    f"{passaram_porteiro/total_msgs*100:.1f}% filtrado pela IA")
        col4.metric("☣️ Toxicidade Média", f"{tox_media:.3f}" if pd.notna(tox_media) else "—")

        st.divider()
        col_a, col_b = st.columns(2)

        with col_a:
            st.subheader("Distribuição de Ações")
            contagem = df_bronze["acao"].value_counts().reset_index()
            contagem.columns = ["acao", "quantidade"]
            cores = [COR_ACAO.get(a, "#999") for a in contagem["acao"]]
            fig_pizza = px.pie(
                contagem, values="quantidade", names="acao",
                color_discrete_sequence=cores,
                hole=0.4,
            )
            fig_pizza.update_traces(textinfo="percent+label")
            fig_pizza.update_layout(showlegend=False, margin=dict(t=0, b=0, l=0, r=0))
            st.plotly_chart(fig_pizza, use_container_width=True)

        with col_b:
            st.subheader("Mensagens por Servidor")
            por_servidor = (
                df_bronze.groupby("server_id")["message_id"]
                .count()
                .reset_index()
                .rename(columns={"message_id": "total"})
                .sort_values("total", ascending=True)
            )
            fig_bar = px.bar(
                por_servidor, x="total", y="server_id", orientation="h",
                color="total", color_continuous_scale="Blues",
                labels={"total": "Mensagens", "server_id": "Servidor"},
            )
            fig_bar.update_layout(coloraxis_showscale=False, margin=dict(t=0))
            st.plotly_chart(fig_bar, use_container_width=True)

        # Timeline
        if "recebido_em" in df_bronze.columns:
            st.subheader("Volume ao Longo do Tempo")
            df_bronze["recebido_em"] = pd.to_datetime(df_bronze["recebido_em"])
            df_timeline = (
                df_bronze.set_index("recebido_em")
                .resample("1min")["message_id"]
                .count()
                .reset_index()
                .rename(columns={"message_id": "mensagens", "recebido_em": "minuto"})
            )
            fig_line = px.line(
                df_timeline, x="minuto", y="mensagens",
                labels={"mensagens": "Mensagens/min", "minuto": ""},
            )
            fig_line.update_traces(fill="tozeroy", line_color="#4B9CFF")
            st.plotly_chart(fig_line, use_container_width=True)


# ══════════════════════════════════════════════
# TAB 2 — FEED DE MENSAGENS
# ══════════════════════════════════════════════
with tab_feed:
    st.header("📨 Feed de Mensagens Processadas")

    col_f1, col_f2 = st.columns([1, 3])
    with col_f1:
        srv_filtro = st.selectbox("Filtrar por servidor", ["Todos"] + SERVIDORES)
    with col_f2:
        acao_filtro = st.multiselect(
            "Filtrar por ação",
            ["ban", "alerta", "ignora", "nenhuma", "observando"],
            default=["ban", "alerta", "ignora", "nenhuma", "observando"],
        )

    sql = """
        SELECT message_id, server_id, user_id,
               LEFT(texto, 80) AS texto,
               score_porteiro, passou_porteiro,
               score_toxicidade, categoria, acao,
               recebido_em
        FROM bronze_eventos
        ORDER BY recebido_em DESC
        LIMIT 200
    """
    df_feed = query_df(sql)

    if not df_feed.empty:
        if srv_filtro != "Todos":
            df_feed = df_feed[df_feed["server_id"] == srv_filtro]
        if acao_filtro:
            df_feed = df_feed[df_feed["acao"].isin(acao_filtro)]

        def cor_linha(row):
            cor = COR_ACAO.get(row["Ação"], "#FFFFFF") + "33"
            return [f"background-color: {cor}"] * len(row)

        df_display = df_feed.rename(columns={
            "message_id": "ID",
            "server_id": "Servidor",
            "user_id": "Usuário",
            "texto": "Mensagem",
            "score_porteiro": "Score Porteiro",
            "passou_porteiro": "Passou?",
            "score_toxicidade": "Score Tox.",
            "categoria": "Categoria",
            "acao": "Ação",
            "recebido_em": "Recebido em",
        })

        st.dataframe(
            df_display.style.apply(cor_linha, axis=1),
            use_container_width=True,
            height=500,
        )
        st.caption(f"Exibindo {len(df_feed)} mensagens")
    else:
        st.info("Nenhuma mensagem ainda. Use o Simulador para gerar dados.")


# ══════════════════════════════════════════════
# TAB 3 — CONTEXTO DOS SERVIDORES (IA)
# ══════════════════════════════════════════════
with tab_contexto:
    st.header("🧠 Perfis de Contexto dos Servidores")
    st.caption(
        "Cada servidor tem um perfil estatístico que a IA consulta para adaptar "
        "sua decisão ao contexto específico daquela comunidade."
    )

    df_ctx = query_df("SELECT * FROM ai_server_context ORDER BY atualizado_em DESC")

    if df_ctx.empty:
        st.warning(
            "Nenhum perfil criado ainda. Use o botão abaixo para pré-popular "
            "os perfis de demonstração ou aguarde o job do Airflow."
        )
        if st.button("🌱 Pré-popular perfis de demonstração"):
            r = api_post("/admin/seed-contextos", {})
            if r:
                st.success(f"Perfis criados: {r.get('servidores_populados', [])}")
                time.sleep(1)
                st.rerun()
    else:
        col_seed, _ = st.columns([1, 3])
        with col_seed:
            if st.button("🔄 Recriar perfis demo"):
                r = api_post("/admin/seed-contextos", {})
                if r:
                    st.success("Perfis atualizados!")
                    time.sleep(0.5)
                    st.rerun()

        for _, row in df_ctx.iterrows():
            modo = "🔵 TREINO" if row.get("em_modo_treino") else "🟢 ATIVO"
            tox = float(row.get("toxicity_level", 0))

            with st.expander(f"**{row['server_id']}** — {modo} | Toxicidade: {tox:.2f}", expanded=True):
                c1, c2, c3 = st.columns(3)
                c1.metric("Mensagens observadas", f"{row.get('mensagens_observadas', 0):,}")
                c2.metric("Nível de toxicidade", f"{tox:.3f}")
                c3.metric("Modo", "Treino 🔵" if row.get("em_modo_treino") else "Ativo 🟢")

                # Gauge de toxicidade
                fig_gauge = go.Figure(go.Indicator(
                    mode="gauge+number",
                    value=tox,
                    domain={"x": [0, 1], "y": [0, 1]},
                    gauge={
                        "axis": {"range": [0, 1]},
                        "bar": {"color": "#FF4B4B" if tox > 0.6 else "#FFA500" if tox > 0.3 else "#00CC66"},
                        "steps": [
                            {"range": [0, 0.3], "color": "#E8F5E9"},
                            {"range": [0.3, 0.6], "color": "#FFF8E1"},
                            {"range": [0.6, 1], "color": "#FFEBEE"},
                        ],
                    },
                    title={"text": "Toxicidade Geral do Grupo"},
                ))
                fig_gauge.update_layout(height=200, margin=dict(t=30, b=0, l=0, r=0))
                st.plotly_chart(fig_gauge, use_container_width=True)

                # Vocab map
                vocab = row.get("vocab_map", {})
                if isinstance(vocab, str):
                    vocab = json.loads(vocab)
                if vocab:
                    st.markdown("**📚 Vocabulário específico deste grupo:**")
                    df_vocab = pd.DataFrame(
                        list(vocab.items()), columns=["Termo", "Peso de Suspeita"]
                    ).sort_values("Peso de Suspeita", ascending=False)
                    fig_vocab = px.bar(
                        df_vocab, x="Peso de Suspeita", y="Termo", orientation="h",
                        color="Peso de Suspeita",
                        color_continuous_scale=["green", "yellow", "red"],
                        range_color=[0, 1],
                    )
                    fig_vocab.update_layout(
                        showlegend=False,
                        coloraxis_showscale=False,
                        height=max(150, len(df_vocab) * 35),
                        margin=dict(t=0, b=0),
                    )
                    st.plotly_chart(fig_vocab, use_container_width=True)

                # Conflict patterns
                patterns = row.get("conflict_patterns", [])
                if isinstance(patterns, str):
                    patterns = json.loads(patterns)
                if patterns:
                    st.markdown("**⚡ Padrões de conflito conhecidos:**")
                    for p in patterns:
                        st.markdown(f"  - `{p}`")

                # Metadata
                meta = row.get("metadata", {})
                if isinstance(meta, str):
                    meta = json.loads(meta)
                if meta.get("tom_geral"):
                    st.info(f"💬 **Tom geral:** {meta['tom_geral']}")


# ══════════════════════════════════════════════
# TAB 4 — SIMULADOR
# ══════════════════════════════════════════════
with tab_simulador:
    st.header("🎮 Simulador de Mensagens")
    st.caption("Processa mensagens pela cascata completa de 3 estágios em tempo real.")

    # Setup inicial
    with st.expander("⚙️ Setup (execute na primeira vez)", expanded=False):
        st.markdown(
            "Antes de usar o simulador, é recomendado pré-popular os perfis de contexto "
            "para demonstrar a moderação sensível ao contexto."
        )
        if st.button("🌱 Pré-popular perfis de demonstração (seed)"):
            r = api_post("/admin/seed-contextos", {})
            if r:
                st.success(f"✅ Perfis criados para: {', '.join(r.get('servidores_populados', []))}")

    st.divider()

    # ── Modo: Mensagem individual ──
    st.subheader("🔬 Processar uma mensagem")

    col_s1, col_s2 = st.columns([2, 1])
    with col_s1:
        servidor_sel = st.selectbox("Servidor de destino", SERVIDORES, key="srv_single")
        usuario_sel = st.text_input("ID do usuário", value=f"user_{random.randint(1000,9999)}", key="usr_single")

        # Sugestões de mensagem
        st.markdown("**Escolha um exemplo ou escreva abaixo:**")
        cols_ex = st.columns(3)
        msg_selecionada = ""
        for i, (rotulo, exemplos) in enumerate(MENSAGENS_EXEMPLO.items()):
            with cols_ex[i]:
                if st.button(rotulo, use_container_width=True):
                    msg_selecionada = random.choice(exemplos)
                    st.session_state["texto_msg"] = msg_selecionada

        texto_msg = st.text_area(
            "Mensagem",
            value=st.session_state.get("texto_msg", ""),
            height=80,
            key="texto_msg",
            placeholder="Digite uma mensagem ou clique em uma sugestão acima...",
        )

    with col_s2:
        st.markdown("<br>" * 6, unsafe_allow_html=True)
        processar = st.button("🚀 Processar Mensagem", use_container_width=True, type="primary")

    if processar and texto_msg.strip():
        with st.spinner("Processando pela cascata de 3 estágios..."):
            resultado = api_post("/mensagem", {
                "server_id": servidor_sel,
                "channel_id": f"{servidor_sel}_geral",
                "user_id": usuario_sel,
                "texto": texto_msg,
            })

        if resultado:
            acao = resultado.get("acao_final", "nenhuma")
            cor = COR_ACAO.get(acao, "#999")
            emoji = EMOJI_ACAO.get(acao, acao)

            st.markdown(f"""
            <div style="
                border: 3px solid {cor};
                border-radius: 12px;
                padding: 20px;
                margin: 10px 0;
                background: {cor}18;
            ">
                <h2 style="color: {cor}; margin: 0;">Decisão Final: {emoji}</h2>
            </div>
            """, unsafe_allow_html=True)

            st.markdown("### 📋 Detalhe dos 3 Estágios")

            # Estágio 1
            e1 = resultado.get("estagio1_porteiro", {})
            passou = e1.get("passou", False)
            with st.container(border=True):
                col_e1a, col_e1b = st.columns([3, 1])
                with col_e1a:
                    st.markdown("#### 🚪 Estágio 1 — Porteiro Local")
                    st.markdown(
                        f"Score de suspeita: **{e1.get('score', 0):.3f}** "
                        f"(threshold: {e1.get('threshold', 0.3)})"
                    )
                    st.progress(min(e1.get("score", 0), 1.0))
                with col_e1b:
                    if passou:
                        st.success("✅ PASSOU")
                    else:
                        st.error("🚫 DESCARTADO")
                        st.caption("Sem chamada de IA — economia de custo")

            # Estágio 2
            e2 = resultado.get("estagio2_classificador")
            if e2:
                with st.container(border=True):
                    col_e2a, col_e2b = st.columns([3, 1])
                    with col_e2a:
                        st.markdown("#### 🤖 Estágio 2 — Classificador Gemini")
                        if e2.get("modo_treino"):
                            st.info("Servidor em modo treino — IA observa sem classificar")
                        elif e2.get("erro"):
                            st.warning(f"Erro na classificação: {e2['erro']}")
                        else:
                            score2 = e2.get("score", 0)
                            st.markdown(
                                f"Score de toxicidade: **{score2:.3f}** | "
                                f"Categoria: **{e2.get('categoria', '—')}** | "
                                f"Sugestão do LLM: **{e2.get('acao_sugerida_llm', '—')}**"
                            )
                            st.progress(min(score2, 1.0))
                    with col_e2b:
                        if not e2.get("modo_treino") and not e2.get("erro"):
                            st.info(f"Score: {e2.get('score', 0):.3f}")

            # Estágio 3
            e3 = resultado.get("estagio3_decisao")
            if e3:
                with st.container(border=True):
                    st.markdown("#### ⚖️ Estágio 3 — Política de Decisão")
                    st.markdown(
                        f"Score `{e3.get('score_usado', 0):.3f}` → "
                        f"{'`>= 0.85`→ **BAN**' if e3.get('score_usado', 0) >= 0.85 else '`>= 0.50`→ **ALERTA**' if e3.get('score_usado', 0) >= 0.50 else '`< 0.50`→ **IGNORA**'}"
                    )
                    st.caption(
                        "A política é determinística e local — não confia ciegamente na sugestão do LLM. "
                        "Decisão auditável e consistente (Seção 1.3 da especificação)."
                    )

            if resultado.get("em_modo_treino"):
                st.warning(
                    "⚠️ Este servidor está em **modo treino** (poucos dados históricos). "
                    "Use o botão de seed no Setup para ativar a moderação completa."
                )

    st.divider()

    # ── Modo: Lote ──
    st.subheader("📦 Enviar lote de mensagens simuladas")
    col_b1, col_b2, col_b3, col_b4 = st.columns(4)
    srv_lote = col_b1.selectbox("Servidor", SERVIDORES, key="srv_lote")
    qtd_lote = col_b2.slider("Quantidade", 5, 100, 20)
    prop_sus = col_b3.slider("% suspeitas", 0, 100, 30) / 100
    executar_lote = col_b4.button("🚀 Enviar Lote", use_container_width=True, type="primary")

    if executar_lote:
        msgs_normais = [
            "alguém quer jogar mais tarde?", "boa noite galera", "que jogo legal!",
            "vamos fazer call?", "qual a dica de vocês?", "top demais esse servidor",
            "acabei de chegar, o que perdí?", "alguém viu o jogo ontem?",
            "boa tarde pessoal", "que meme incrível",
        ]
        msgs_suspeitas = [
            "você é um idiota completo", "isso é lixo", "cala a boca seu incompetente",
            "odeio esse servidor", "vai se ferrar", "que merda",
            "burro demais esse time", "ban esse inútil", "você não sabe nada",
            "idiota, aprende a jogar",
        ]

        barra = st.progress(0, text="Processando...")
        resultados_lote = []

        for i in range(qtd_lote):
            eh_sus = random.random() < prop_sus
            texto = random.choice(msgs_suspeitas if eh_sus else msgs_normais)
            r = api_post("/mensagem", {
                "server_id": srv_lote,
                "channel_id": f"{srv_lote}_geral",
                "user_id": f"user_{random.randint(1000, 9999)}",
                "texto": texto,
            })
            if r:
                resultados_lote.append({
                    "Texto": texto[:50] + "..." if len(texto) > 50 else texto,
                    "Ação": EMOJI_ACAO.get(r.get("acao_final"), r.get("acao_final")),
                    "Score Porteiro": r.get("estagio1_porteiro", {}).get("score", 0),
                    "Score Tox.": r.get("estagio2_classificador", {}).get("score") if r.get("estagio2_classificador") else None,
                })
            barra.progress((i + 1) / qtd_lote, text=f"Processando {i+1}/{qtd_lote}...")

        barra.empty()

        if resultados_lote:
            df_lote = pd.DataFrame(resultados_lote)
            st.success(f"✅ {len(resultados_lote)} mensagens processadas!")

            # Resumo rápido
            acoes = df_lote["Ação"].value_counts()
            cols_res = st.columns(len(acoes))
            for i, (acao, cnt) in enumerate(acoes.items()):
                cols_res[i].metric(acao, cnt)

            st.dataframe(df_lote, use_container_width=True)


# ══════════════════════════════════════════════
# TAB 5 — ARQUITETURA
# ══════════════════════════════════════════════
with tab_arq:
    st.header("🏗️ Arquitetura do Sistema")

    st.markdown("""
    ## Dois Fluxos Paralelos com Propósitos Diferentes

    > **Fluxo 1 decide e termina. Fluxo 2 acumula e nunca decide.**

    ---

    ### 🔴 Fluxo 1 — Decisão em Tempo Real

    ```
    Mensagem chega
        │
        ▼
    ┌─────────────────────────────────────────────────────┐
    │ ESTÁGIO 1 — Porteiro (LOCAL, < 5ms)                 │
    │ Calcula score de suspeita contra vocabulário global  │
    │ + vocab_map específico do servidor (do Redis)         │
    │ Score < 0.3 → DESCARTA (sem chamar IA = sem custo)   │
    └─────────────────────────────────────────────────────┘
        │ (score >= 0.3)
        ▼
    ┌─────────────────────────────────────────────────────┐
    │ ESTÁGIO 2 — Classificador Gemini (< 300ms)          │
    │ Recebe: texto + perfil COMPLETO do servidor          │
    │ Retorna: {score, categoria, acao_sugerida}           │
    └─────────────────────────────────────────────────────┘
        │
        ▼
    ┌─────────────────────────────────────────────────────┐
    │ ESTÁGIO 3 — Política Determinística (< 1ms)         │
    │ score >= 0.85 → BAN                                  │
    │ score >= 0.50 → ALERTA                               │
    │ score <  0.50 → IGNORA                               │
    │ (NÃO confia cegamente no LLM — auditável)            │
    └─────────────────────────────────────────────────────┘
    ```

    ---

    ### 🔵 Fluxo 2 — Armazenamento (Padrão Medalhão)

    | Camada | Conteúdo | Atualização |
    |--------|----------|-------------|
    | **Bronze** | Mensagem intacta + resultado do Fluxo 1 | Contínua (por mensagem) |
    | **Silver** | Mesmo dado limpo: sem duplicata, sem nulo, texto normalizado | A cada 5 min (Airflow) |
    | **Gold** | Métricas agregadas por servidor (sem texto pessoal) | A cada 15 min (Airflow) |

    ---

    ### 🧠 Fonte de Contexto — O Diferencial do Sistema

    A mesma mensagem **pode ser ofensiva em um servidor e corriqueira em outro**.
    O perfil estatístico por servidor (`ai_server_context`) é o que torna isso possível:

    ```json
    {
      "server_id": "sv_jogos",
      "em_modo_treino": false,
      "toxicity_level": 0.3,
      "vocab_map": {"hack": 0.7, "noob": 0.4, "burro": 0.5},
      "conflict_patterns": ["você é um noob", "vai se lascar"],
      "metadata": {"tom_geral": "Grupo competitivo, linguagem agressiva é comum"}
    }
    ```

    ---

    ### 🛠️ Stack de Tecnologias
    """)

    col_t1, col_t2 = st.columns(2)
    with col_t1:
        st.markdown("""
        | Componente | Tecnologia | Papel |
        |---|---|---|
        | Mensageria | **Apache Kafka 3.7 (KRaft)** | Transporte de eventos |
        | Processamento | **Apache Spark 3.5** | Streaming + jobs batch |
        | Cache | **Redis 7.2** | Perfis de servidor em memória |
        | Banco relacional | **PostgreSQL 16** | Bronze/Silver/Gold + contexto |
        """)
    with col_t2:
        st.markdown("""
        | Componente | Tecnologia | Papel |
        |---|---|---|
        | Data Lake | **MinIO** | Parquet Bronze/Silver/Gold |
        | Orquestração | **Apache Airflow 2.9** | Agendamento dos jobs batch |
        | IA | **Google Gemini 2.5 Flash** | Classificação contextual |
        | API | **FastAPI** | Gateway de ação |
        | Dashboard | **Streamlit** | Esta interface |
        """)

    st.markdown("""
    ---

    ### 📐 Premissa de Capacidade

    > **Por que o Porteiro não é opcional?**

    - Uma chamada ao Gemini custa ~150–800ms de latência.
    - Volume alvo: **5.000–10.000 mensagens/segundo**.
    - Se 100% do tráfego chamasse o LLM: inviável mesmo com alto paralelismo.
    - **O Porteiro precisa filtrar ≥ 90% do tráfego** antes de qualquer chamada de IA.
    - Apenas a minoria que passa do porteiro (suspeitas) aciona o Gemini.

    Isso não é uma otimização — **é um requisito de capacidade** que define se a arquitetura
    é viável no volume declarado.
    """)


# ──────────────────────────────────────────────
# Auto-refresh
# ──────────────────────────────────────────────
if auto_refresh:
    time.sleep(5)
    st.rerun()
