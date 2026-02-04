# Projeto de Migração Event-Driven (CDC + Kafka Streams)

Este projeto demonstra uma arquitetura de microsserviços orientada a eventos (EDA) utilizando Spring Boot 4, Kafka, Debezium e Kafka Connect. O objetivo é capturar inserções em uma tabela legado, transformar os dados em tempo real e inseri-los em uma nova tabela de destino.

## Arquitetura

O fluxo de dados segue a seguinte ordem:

1.  **Entrada:** Usuário insere dados na tabela `public.pessoa` (PostgreSQL) via API REST.
2.  **CDC (Source):** O **Debezium** monitora o log de transações (WAL) do Postgres e publica o evento no tópico `nova-pessoa`.
3.  **Processamento:** O **Kafka Streams** (Spring Boot) consome o evento, transforma o campo `nome` para `nome_fantasia` e envelopa o JSON com um Schema explícito.
4.  **Saída (Sink):** O **Confluent JDBC Sink Connector** lê o tópico processado e faz um UPSERT na tabela `public.pessoa_migrada`.

## Tecnologias

* **Java 25** & **Gradle**
* **Spring Boot 4+** (Web, Data JPA, Kafka Streams)
* **Apache Kafka** & **Zookeeper**
* **Kafka Connect** (Com plugins Debezium Postgres & Confluent JDBC)
* **PostgreSQL 15**
* **Docker** & **Docker Compose**

---

## Configuração do Ambiente

### 1. Pré-requisitos do Kafka Connect
Como o conector JDBC nativo do Debezium não suporta escrita genérica robusta, utilizamos o conector da **Confluent**.

1. Crie uma pasta chamada `plugins` na raiz do projeto.
2. Baixe o [Confluent JDBC Connector](https://www.confluent.io/hub/confluentinc/kafka-connect-jdbc).
3. Extraia o conteúdo dentro da pasta `plugins` (ex: `plugins/confluentinc-kafka-connect-jdbc-10.7.4`).
4. Certifique-se de que o `docker-compose.yaml` monta este volume:
   ```yaml
   volumes:
     - ./plugins:/kafka/connect/plugins-custom

---

## 2\. Inicialização

### Suba a infraestrutura

Execute o comando abaixo no terminal:

Bash

```
docker-compose up -d
```

> \[TIP\] **Aguarde a prontidão:** Certifique-se de que o **Kafka Connect** esteja totalmente operacional antes de prosseguir. Você pode verificar os logs ou acessar o **Kafka UI** em: [http://localhost:8080](https://www.google.com/search?q=http://localhost:8080).

---

## Configuração dos Conectores (Kafka Connect)

Após subir os containers, registre os conectores via API REST ou através da interface do Kafka UI.

### 1\. Source Connector (Debezium)

**Objetivo:** Captura mudanças na tabela `pessoa` e as envia para o tópico `nova-pessoa`.

-   **Endpoint:** `POST http://localhost:8083/connectors`

-   **Payload JSON:**


JSON

```
{
  "name": "postgres-source-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "appdb",
    "topic.prefix": "dbserver1",
    "table.include.list": "public.pessoa",
    "plugin.name": "pgoutput",
    "transforms": "unwrap,reroute",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.add.fields": "op,table",
    "transforms.reroute.type": "io.debezium.transforms.ByLogicalTableRouter",
    "transforms.reroute.topic.regex": "dbserver1.public.pessoa",
    "transforms.reroute.topic.replacement": "nova-pessoa"
  }
}
```

### 2\. Sink Connector (Confluent JDBC)

**Objetivo:** Lê o tópico `nova-pessoa-migrada` e insere na tabela `pessoa_migrada`._Nota: Este conector espera que o Spring Boot envie o envelope de Schema (schema + payload)._

-   **Endpoint:** `POST http://localhost:8083/connectors`

-   **Payload JSON:**


JSON

```
{
  "name": "jdbc-sink-confluent",
  "config": {
    "auto.create": "true",
    "auto.evolve": "true",
    "connection.password": "postgres",
    "connection.url": "jdbc:postgresql://postgres:5432/appdb",
    "connection.user": "postgres",
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "errors.deadletterqueue.context.headers.enable": "true",
    "errors.deadletterqueue.rejection.reason.header.name": "error-reason",
    "errors.deadletterqueue.topic.name": "nova-pessoa-erro-banco",
    "errors.log.enable": "true",
    "errors.tolerance": "all",
    "insert.mode": "upsert",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "true",
    "name": "jdbc-sink-confluent",
    "pk.fields": "documento",
    "pk.mode": "record_key",
    "table.name.format": "public.pessoa_migrada",
    "tasks.max": "1",
    "topics": "nova-pessoa-migrada",
    "transforms": "extractKey",
    "transforms.extractKey.field": "documento",
    "transforms.extractKey.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "true"
  }
}
```

---

## Como Testar

1.  **Inicie a Aplicação Java:** Rode a classe principal do Spring Boot.

2.  **Faça uma Requisição:** Utilize cURL ou Postman para criar um registro:

    Bash

    ```
    curl -X POST http://localhost:9266/pessoas \
    -H "Content-Type: application/json" \
    -d '{"documento": "998877", "nome": "Empresa Teste LTDA"}'
    ```

3.  **Verifique o Banco de Dados:** Acesse o Postgres e valide a migração.

    SQL

    ```
    -- Conecte no banco: docker exec -it <container_id> psql -U postgres -d appdb
    SELECT * FROM public.pessoa_migrada;
    ```


**Resultado esperado:**

| documento | nome\_fantasia |
| --- | --- |
| 998877 | Empresa Teste LTDA |

Export to Sheets

---

## Notas de Implementação

-   **Tratamento de Schemas:** O Kafka Streams foi configurado para construir manualmente o schema JSON antes de enviar para o tópico de saída. Isso é necessário porque o `JdbcSinkConnector` exige metadados de tipo para mapear colunas corretamente quando `auto.create` ou `upsert` são utilizados.

-   **Chave Primária:** Utilizamos a estratégia `pk.mode=record_key` no Sink Connector, garantindo que a chave do Kafka (Documento) seja usada como Chave Primária no banco de destino.


---
