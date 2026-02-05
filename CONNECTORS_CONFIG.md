# Projeto de Migração Event-Driven (CDC + Kafka Streams)

## Configuração dos Conectores (Kafka Connect)

Após subir os containers, registre os conectores via API REST ou através da interface do Kafka UI.

### 1\. Source Connector (Debezium)

**Objetivo:** Captura mudanças na tabela `pessoa` e as envia para o tópico `nova-pessoa`.

-   **Endpoint:** `POST http://localhost:8083/connectors`

-   **Payload JSON:**


JSON

```
{
  "name": "source-pessoa-fisica",
  "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.dbname": "appdb",
      "database.hostname": "postgres",
      "database.password": "postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "decimal.handling.mode": "double",
      "name": "source-pessoa-fisica",
      "plugin.name": "pgoutput",
      "table.include.list": "public.pessoa_fisica",
      "tasks.max": "1",
      "time.precision.mode": "connect",
      "topic.prefix": "dbserver1",
      "transforms": "unwrap",
      "transforms.unwrap.add.fields": "op,table",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState"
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
  "name": "sink-usuario-staging",
  "config": {
      "auto.create": "false",
      "auto.evolve": "false",
      "connection.password": "postgres",
      "connection.url": "jdbc:postgresql://postgres:5432/appdb",
      "connection.user": "postgres",
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "errors.deadletterqueue.context.headers.enable": "true",
      "errors.deadletterqueue.topic.name": "dlq-usuario-staging",
      "errors.deadletterqueue.topic.replication.factor": "1",
      "errors.log.enable": "true",
      "errors.log.include.messages": "true",
      "errors.tolerance": "all",
      "insert.mode": "upsert",
      "key.converter": "org.apache.kafka.connect.storage.StringConverter",
      "name": "sink-usuario-staging",
      "pk.fields": "uuid_origem",
      "pk.mode": "record_key",
      "table.name.format": "public.usuario_staging",
      "tasks.max": "1",
      "topics": "topico-usuario-staging",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true"
    }
}
```