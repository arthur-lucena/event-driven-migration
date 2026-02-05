package br.avml.eda;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.util.Map;


@Configuration
@EnableKafka
@EnableKafkaStreams
public class KafkaStreamsConfig {

//    @Bean
//    public KStream<String, JsonNode> kStream2(StreamsBuilder builder) {
//        ObjectMapper mapper = new ObjectMapper();
//
//        // TODO deprecated JsonSerde
//        JsonSerde<JsonNode> jsonSerde = new JsonSerde<>(JsonNode.class, mapper);
//
//        Map<String, Object> serdeProps = Map.of(
//                JsonDeserializer.USE_TYPE_INFO_HEADERS, false,
//                JsonDeserializer.TRUSTED_PACKAGES, "*",
//                JsonDeserializer.VALUE_DEFAULT_TYPE, JsonNode.class
//        );
//        jsonSerde.configure(serdeProps, false);
//
//        KStream<String, JsonNode> stream = builder.stream("nova-pessoa", Consumed.with(Serdes.String(), jsonSerde));
//
//        KStream<String, JsonNode> transformedStream = stream
//            .filter((key, value) -> value != null && value.has("payload"))
//            .mapValues(value -> {
//                JsonNode payloadOrigem = value.get("payload");
//
//                ObjectNode novoPayload = mapper.createObjectNode();
//
//                if (payloadOrigem.hasNonNull("documento")) {
//                    novoPayload.put("documento", payloadOrigem.get("documento").asText());
//                }
//
//                if (payloadOrigem.hasNonNull("nome")) {
//                    novoPayload.put("nome_fantasia", payloadOrigem.get("nome").asText());
//                }
//
//                ObjectNode schema = mapper.createObjectNode();
//                schema.put("type", "struct");
//                schema.put("optional", false);
//                schema.put("name", "pessoa_migrada_schema"); // Nome arbitrário
//
//                var fields = schema.putArray("fields");
//
//                ObjectNode fieldDoc = fields.addObject();
//                fieldDoc.put("type", "string");
//                fieldDoc.put("optional", false);
//                fieldDoc.put("field", "documento");
//
//                ObjectNode fieldNome = fields.addObject();
//                fieldNome.put("type", "string");
//                fieldNome.put("optional", true);
//                fieldNome.put("field", "nome_fantasia");
//
//                ObjectNode envelope = mapper.createObjectNode();
//                envelope.set("schema", schema);
//                envelope.set("payload", novoPayload);
//
//                return (JsonNode) envelope;
//            })
//            .selectKey((key, value) -> value.get("payload").get("documento").asText());
//
//        transformedStream.to("nova-pessoa-migrada", Produced.with(Serdes.String(), jsonSerde));
//
//        return stream;
//    }

    @Bean
    public KStream<String, JsonNode> kStream(StreamsBuilder builder) {
        ObjectMapper mapper = new ObjectMapper();

        JsonSerde<JsonNode> jsonSerde = new JsonSerde<>(JsonNode.class, mapper);

        Map<String, Object> serdeProps = Map.of(
            JsonDeserializer.USE_TYPE_INFO_HEADERS, false,
            JsonDeserializer.TRUSTED_PACKAGES, "*",
            JsonDeserializer.VALUE_DEFAULT_TYPE, JsonNode.class
        );
        jsonSerde.configure(serdeProps, false);

        KStream<String, JsonNode> stream = builder.stream("dbserver1.public.pessoa_fisica", Consumed.with(Serdes.String(), jsonSerde));

        KStream<String, JsonNode> transformedStream = stream
            .filter((key, value) -> value != null && value.has("payload"))
            .mapValues(value -> {
                JsonNode payloadOrigem = value.get("payload");

                // O Debezium com "unwrap" pode mandar null em deleções. Proteção:
                if (payloadOrigem == null || payloadOrigem.isNull()) return null;

                // 1. Criar Payload para a Tabela Staging
                ObjectNode novoPayload = mapper.createObjectNode();

                // UUID (Será a PK da staging)
                if (payloadOrigem.hasNonNull("uuid_origem")) {
                    novoPayload.put("uuid_origem", payloadOrigem.get("uuid_origem").asText());
                }
                novoPayload.put("documento", payloadOrigem.path("documento").asText(null));
                novoPayload.put("nome", payloadOrigem.path("nome").asText(null));

                // Tratamento de Data: Debezium envia dias desde 1970.
                // O JDBC Sink precisa de yyyy-MM-dd ou Timestamp.
                // Simplificação: Vamos passar como String se o banco aceitar, ou long.
                if (payloadOrigem.hasNonNull("data_nascimento")) {
                    // Assumindo que o Debezium envie "yyyy-MM-dd" (se configurado como String)
                    // Se vier Inteiro, precisaria converter. Vamos assumir String aqui.
                    novoPayload.put("data_nascimento", payloadOrigem.get("data_nascimento").asText());
                }

                // 2. Criar Schema (Envelope) - Obrigatório para JDBC Sink sem Registry
                ObjectNode schema = mapper.createObjectNode();
                schema.put("type", "struct");
                schema.put("name", "usuario_staging_schema");

                var fields = schema.putArray("fields");
                fields.addObject().put("type", "string").put("field", "uuid_origem").put("optional", false);
                fields.addObject().put("type", "string").put("field", "documento").put("optional", true);
                fields.addObject().put("type", "string").put("field", "nome").put("optional", true);
                // Use "int64" ou "string" dependendo de como o postgres espera a data via JDBC
                fields.addObject().put("type", "string").put("field", "data_nascimento").put("optional", true);

                ObjectNode envelope = mapper.createObjectNode();
                envelope.set("schema", schema);
                envelope.set("payload", novoPayload);

                return (JsonNode) envelope;
            })
            .filter((k, v) -> v != null) // Remove nulos
            // Seleciona o UUID como chave da mensagem
            .selectKey((key, value) -> value.get("payload").get("uuid_origem").asText());

        transformedStream.to("topico-usuario-staging", Produced.with(Serdes.String(), jsonSerde));

        return stream;
    }
}