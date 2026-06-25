\connect sentinel_ai;

-- ============================================================
-- FLUXO 2 — BRONZE: mensagem intacta + resultado do Fluxo 1 anexado
-- ============================================================
CREATE TABLE IF NOT EXISTS bronze_eventos (
    id                BIGSERIAL PRIMARY KEY,
    message_id        TEXT NOT NULL UNIQUE,
    server_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL,
    user_id           TEXT NOT NULL,
    texto             TEXT NOT NULL,
    criado_em         TIMESTAMPTZ NOT NULL,
    score_porteiro    NUMERIC(4,3),
    passou_porteiro   BOOLEAN NOT NULL DEFAULT FALSE,
    score_toxicidade  NUMERIC(4,3),
    categoria         TEXT,
    acao              TEXT NOT NULL DEFAULT 'nenhuma',
    processado_silver BOOLEAN NOT NULL DEFAULT FALSE,
    recebido_em       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bronze_server ON bronze_eventos(server_id);
CREATE INDEX IF NOT EXISTS idx_bronze_pendente ON bronze_eventos(processado_silver) WHERE processado_silver = FALSE;

-- ============================================================
-- FLUXO 2 — SILVER: mesma granularidade, limpo
-- ============================================================
CREATE TABLE IF NOT EXISTS silver_eventos (
    id                BIGSERIAL PRIMARY KEY,
    message_id        TEXT NOT NULL UNIQUE,
    server_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL,
    user_id           TEXT NOT NULL,
    texto_normalizado TEXT NOT NULL,
    criado_em         TIMESTAMPTZ NOT NULL,
    hora_dia          SMALLINT NOT NULL,
    score_toxicidade  NUMERIC(4,3),
    categoria         TEXT,
    acao              TEXT NOT NULL,
    processado_em     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_silver_server ON silver_eventos(server_id);

-- ============================================================
-- FLUXO 2 — GOLD: agregação por servidor, alimenta o dashboard
-- ============================================================
CREATE TABLE IF NOT EXISTS gold_dashboard_metrics (
    server_id            TEXT PRIMARY KEY,
    total_mensagens      BIGINT NOT NULL DEFAULT 0,
    total_analisadas     BIGINT NOT NULL DEFAULT 0,
    total_acoes          BIGINT NOT NULL DEFAULT 0,
    toxicidade_media     NUMERIC(4,3),
    ultima_acao_em       TIMESTAMPTZ,
    atualizado_em        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_gold_server ON gold_dashboard_metrics(server_id);

-- ============================================================
-- FLUXO 1 — FONTE DE CONTEXTO: conhecimento que a IA consulta
-- (espelhado também no Redis em tempo de execução — ver Seção 7)
-- ============================================================
CREATE TABLE IF NOT EXISTS ai_server_context (
    server_id            TEXT PRIMARY KEY,
    em_modo_treino       BOOLEAN NOT NULL DEFAULT TRUE,
    mensagens_observadas BIGINT NOT NULL DEFAULT 0,
    toxicity_level       NUMERIC(4,3) NOT NULL DEFAULT 0.0,
    vocab_map            JSONB NOT NULL DEFAULT '{}',
    conflict_patterns    JSONB NOT NULL DEFAULT '[]',
    metadata             JSONB NOT NULL DEFAULT '{}',
    criado_em            TIMESTAMPTZ NOT NULL DEFAULT now(),
    atualizado_em        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Feedback humano: moderador confirma ou reverte uma ação.
-- Alimenta a atualização periódica do ai_server_context (Seção 1.4, passo 6).
CREATE TABLE IF NOT EXISTS feedback_humano (
    id                  BIGSERIAL PRIMARY KEY,
    bronze_evento_id    BIGINT NOT NULL REFERENCES bronze_eventos(id),
    moderador_id        TEXT NOT NULL,
    decisao_original    TEXT NOT NULL,
    decisao_revisada    TEXT NOT NULL,
    comentario          TEXT,
    criado_em           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================================================
-- DOMÍNIO TRANSVERSAL — MONITORAMENTO: métricas de execução de jobs
-- ============================================================
CREATE TABLE IF NOT EXISTS pipeline_execucoes (
    id                     BIGSERIAL PRIMARY KEY,
    job_nome               TEXT NOT NULL,
    status                 TEXT NOT NULL,
    registros_processados  INTEGER NOT NULL DEFAULT 0,
    duracao_segundos       NUMERIC(8,3),
    erro_mensagem          TEXT,
    executado_em           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_execucoes_job ON pipeline_execucoes(job_nome, executado_em DESC);

-- ============================================================
-- DOMÍNIO TRANSVERSAL — SEGURANÇA: usuários de banco com privilégio mínimo
-- ============================================================
CREATE USER spark_jobs WITH PASSWORD 'troque_esta_senha_em_producao';
GRANT SELECT, INSERT, UPDATE ON bronze_eventos, silver_eventos, gold_dashboard_metrics TO spark_jobs;
GRANT SELECT ON ai_server_context TO spark_jobs;
GRANT INSERT ON pipeline_execucoes TO spark_jobs;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO spark_jobs;

CREATE USER fastapi_acao WITH PASSWORD 'troque_esta_senha_em_producao';
GRANT SELECT, UPDATE ON bronze_eventos TO fastapi_acao;
GRANT INSERT ON pipeline_execucoes TO fastapi_acao;

CREATE USER metabase_reader WITH PASSWORD 'troque_esta_senha_em_producao';
GRANT SELECT ON gold_dashboard_metrics, pipeline_execucoes TO metabase_reader;
-- metabase_reader NÃO recebe acesso a bronze_eventos nem silver_eventos:
-- essas tabelas contêm texto de mensagem e user_id (dado pessoal), e o
-- Metabase deve expor apenas dado agregado (Seção 9 — Governança).
