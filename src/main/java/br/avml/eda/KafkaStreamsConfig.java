package br.avml.eda;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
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

    @Bean
    public KStream<String, JsonNode> kStream(StreamsBuilder builder) {
        ObjectMapper mapper = new ObjectMapper();

        // TODO deprecated JsonSerde
        JsonSerde<JsonNode> jsonSerde = new JsonSerde<>(JsonNode.class, mapper);

        Map<String, Object> serdeProps = Map.of(
                JsonDeserializer.USE_TYPE_INFO_HEADERS, false,
                JsonDeserializer.TRUSTED_PACKAGES, "*",
                JsonDeserializer.VALUE_DEFAULT_TYPE, JsonNode.class
        );
        jsonSerde.configure(serdeProps, false);

        KStream<String, JsonNode> stream = builder.stream("nova-pessoa", Consumed.with(Serdes.String(), jsonSerde));

        KStream<String, ProcessResult> processedStream = stream
                .filter((key, value) -> value != null && value.has("payload"))
                .mapValues(value -> {
                    try {
                        JsonNode payloadOrigem = value.get("payload");

                        ObjectNode novoPayload = mapper.createObjectNode();

                        if (payloadOrigem.hasNonNull("documento")) {
                            novoPayload.put("documento", payloadOrigem.get("documento").asText());
                        }

                        if (payloadOrigem.hasNonNull("nome")) {
                            novoPayload.put("nome_fantasia", payloadOrigem.get("nome").asText());
                        }

                        ObjectNode schema = mapper.createObjectNode();
                        schema.put("type", "struct");
                        schema.put("optional", false);
                        schema.put("name", "pessoa_migrada_schema"); // Nome arbitrário

                        var fields = schema.putArray("fields");

                        ObjectNode fieldDoc = fields.addObject();
                        fieldDoc.put("type", "string");
                        fieldDoc.put("optional", false);
                        fieldDoc.put("field", "documento");

                        ObjectNode fieldNome = fields.addObject();
                        fieldNome.put("type", "string");
                        fieldNome.put("optional", true);
                        fieldNome.put("field", "nome_fantasia");

                        ObjectNode envelope = mapper.createObjectNode();
                        envelope.set("schema", schema);
                        envelope.set("payload", novoPayload);

                        return new ProcessResult(envelope, null);
                    } catch (Exception e) {
                        ObjectNode errorNode = mapper.createObjectNode();
                        errorNode.put("original_data", value.toString());
                        errorNode.put("error_message", e.getMessage());
                        return new ProcessResult(null, errorNode);
                    }
                });
                // todo adicionar key limpa na mensagem
                // .selectKey((key, value) -> value.get("payload").get("documento").asText())

                Map<String, KStream<String, ProcessResult>> branches = processedStream.split(Named.as("branch-"))
                        .branch((key, result) -> result.isSuccess(), Branched.as("success"))
                        .branch((key, result) -> !result.isSuccess(), Branched.as("failure"))
                        .noDefaultBranch();

                branches.get("branch-success")
                        .mapValues(ProcessResult::getSuccessPayload)
                        .to("nova-pessoa-migrada", Produced.with(Serdes.String(), jsonSerde));

                branches.get("branch-failure")
                        .mapValues(ProcessResult::getErrorPayload)
                        .to("nova-pessoa-erro-transformacao", Produced.with(Serdes.String(), jsonSerde));

                return stream;
    }
}