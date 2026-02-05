CREATE TABLE public.pessoa (
    documento VARCHAR(20) PRIMARY KEY,
    nome VARCHAR(100)
);

CREATE TABLE public.pessoa_migrada (
    documento VARCHAR(20) PRIMARY KEY,
    nome_fantasia VARCHAR(100)
);

-- config necessaria para o debezium funcionar corretamente
ALTER TABLE public.pessoa REPLICA IDENTITY FULL;

CREATE TABLE public.pessoa_fisica (
    uuid_origem UUID PRIMARY KEY,
    documento VARCHAR(20) NOT NULL,
    nome VARCHAR(100) NOT NULL,
    data_nascimento VARCHAR(20) NOT NULL
);
-- Config para o Debezium
ALTER TABLE public.pessoa_fisica REPLICA IDENTITY FULL;

-- 1. Tabela Pai
CREATE TABLE public.usuario (
    id SERIAL PRIMARY KEY, -- Gerado pelo banco
    documento VARCHAR(20) NOT NULL,
    uuid_origem UUID NOT NULL UNIQUE -- Vínculo com a origem
);

-- 2. Tabela Filha
CREATE TABLE public.detalhe_usuario (
    id SERIAL PRIMARY KEY, -- Gerado pelo banco
    usuario_id INTEGER REFERENCES public.usuario(id), -- FK
    nome VARCHAR(100),
    data_nascimento VARCHAR(20)
);

-- 3. Tabela de Staging (Onde o Kafka vai escrever)
-- Ela deve ter a PK igual a chave do Kafka para permitir UPSERT
CREATE TABLE public.usuario_staging (
    uuid_origem UUID PRIMARY KEY,
    documento VARCHAR(20),
    nome VARCHAR(100),
    data_nascimento VARCHAR(20),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- 4. A Mágica: Função para processar os dados
CREATE OR REPLACE FUNCTION processar_usuario_staging()
RETURNS TRIGGER AS $$
DECLARE
v_usuario_id INTEGER;
BEGIN
    -- Verifica se o usuário já existe pelo UUID de origem
    SELECT id INTO v_usuario_id FROM public.usuario WHERE uuid_origem = NEW.uuid_origem;

    IF v_usuario_id IS NOT NULL THEN
        -- CASO 1: ATUALIZAÇÃO
        UPDATE public.usuario
        SET documento = NEW.documento
        WHERE id = v_usuario_id;

        UPDATE public.detalhe_usuario
        SET nome = NEW.nome,
            data_nascimento = NEW.data_nascimento
        WHERE usuario_id = v_usuario_id;
    ELSE
        -- CASO 2: INSERÇÃO
        INSERT INTO public.usuario (documento, uuid_origem)
        VALUES (NEW.documento, NEW.uuid_origem)
        RETURNING id INTO v_usuario_id;

    INSERT INTO public.detalhe_usuario (usuario_id, nome, data_nascimento)
    VALUES (v_usuario_id, NEW.nome, NEW.data_nascimento);
END IF;

RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- 5. Trigger que dispara após o Kafka inserir/atualizar na staging
CREATE TRIGGER trg_processar_usuario
    AFTER INSERT OR UPDATE ON public.usuario_staging
                        FOR EACH ROW EXECUTE FUNCTION processar_usuario_staging();