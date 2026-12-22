package company.vk.edu.distrib.compute.sanya239.moderation;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import company.vk.edu.distrib.compute.moderation.ModerationResultEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;

final class KafkaLinks {
    static final String CREATED = "links.created";
    static final String MODERATED = "links.moderated";
    static final String DEAD_LETTER = "links.created.dlt";
    static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(2);

    private static final String SEPARATOR = "\n";
    private static final int CREATED_FIELD_COUNT = 2;
    private static final int RESULT_FIELD_COUNT = 3;
    private static final String PASSED = "true";
    private static final String REJECTED = "false";

    private KafkaLinks() {
    }

    static KafkaProducer<byte[], byte[]> producer(String bootstrapServers) {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 2_000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5_000
        ), new ByteArraySerializer(), new ByteArraySerializer());
    }

    static byte[] encodeCreated(LinkCreatedEvent event) {
        return bytes(String.join(SEPARATOR, event.createdAt().toString(), event.url()));
    }

    static LinkCreatedEvent decodeCreated(byte[] key, byte[] payload) {
        String id = readId(key);
        String[] fields = fields(payload, CREATED_FIELD_COUNT);
        if (fields[1].isBlank()) {
            throw new IllegalArgumentException("Empty URL");
        }
        return new LinkCreatedEvent(id, fields[1], Instant.parse(fields[0]));
    }

    static byte[] encodeResult(ModerationResultEvent event) {
        return bytes(String.join(SEPARATOR, event.moderatedAt().toString(), event.passed().toString(), event.reason()));
    }

    static ModerationResultEvent decodeResult(byte[] key, byte[] payload) {
        String id = readId(key);
        String[] fields = fields(payload, RESULT_FIELD_COUNT);
        if (!PASSED.equals(fields[1]) && !REJECTED.equals(fields[1])) {
            throw new IllegalArgumentException("Invalid moderation result");
        }
        return new ModerationResultEvent(id, Boolean.parseBoolean(fields[1]), fields[2], Instant.parse(fields[0]));
    }

    static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String readId(byte[] key) {
        String id = decodeUtf8(key);
        if (id.isBlank()) {
            throw new IllegalArgumentException("Empty link ID");
        }
        return id;
    }

    private static String[] fields(byte[] payload, int count) {
        String[] fields = decodeUtf8(payload).split(SEPARATOR, count);
        if (fields.length != count) {
            throw new IllegalArgumentException("Invalid event payload");
        }
        return fields;
    }

    private static String decodeUtf8(byte[] value) {
        if (value == null) {
            throw new IllegalArgumentException("Missing event field");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException exception) {
            throw new IllegalArgumentException("Invalid UTF-8 in event", exception);
        }
    }
}
