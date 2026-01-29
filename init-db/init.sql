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