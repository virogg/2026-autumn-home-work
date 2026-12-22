package company.vk.edu.distrib.compute.sanya239.moderation;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;

import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import company.vk.edu.distrib.compute.moderation.ModerationResultEvent;
import company.vk.edu.distrib.compute.moderation.ModerationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;

final class LinkModerationService implements ModerationService {
    private static final String GROUP = "sanya239-moderators";
    private static final String ERROR_HEADER = "error";
    private static final String REJECTION_REASON = "URL contains a banned word";
    private static final String INVALID_EVENT = "Invalid link creation event";

    private final String bootstrapServers;
    private final List<String> bannedWords;
    private KafkaProducer<byte[], byte[]> producer;
    private KafkaEventConsumer consumer;

    LinkModerationService(String bootstrapServers, List<String> bannedWords) {
        this.bootstrapServers = bootstrapServers;
        this.bannedWords = bannedWords;
    }

    @Override
    public void start() {
        producer = KafkaLinks.producer(bootstrapServers);
        try {
            consumer = new KafkaEventConsumer(bootstrapServers, GROUP, KafkaLinks.CREATED, this::moderate);
            consumer.start();
        } catch (RuntimeException exception) {
            producer.close(KafkaLinks.CLOSE_TIMEOUT);
            throw exception;
        }
    }

    @Override
    public void stop() {
        consumer.stop();
        producer.close(KafkaLinks.CLOSE_TIMEOUT);
    }

    private void moderate(ConsumerRecord<byte[], byte[]> record) throws InterruptedException {
        ProducerRecord<byte[], byte[]> outgoing;
        try {
            LinkCreatedEvent event = KafkaLinks.decodeCreated(record.key(), record.value());
            boolean passed = !containsBannedWord(event.url());
            var result = new ModerationResultEvent(event.id(), passed, passed ? "" : REJECTION_REASON, Instant.now());
            outgoing = new ProducerRecord<>(KafkaLinks.MODERATED, record.key(), KafkaLinks.encodeResult(result));
        } catch (IllegalArgumentException | DateTimeException exception) {
            outgoing = deadLetter(record, exception.getMessage());
        }
        try {
            producer.send(outgoing).get();
        } catch (ExecutionException exception) {
            throw new KafkaException("Couldn't publish moderation outcome", exception);
        }
    }

    private boolean containsBannedWord(String url) {
        if (URI.create(url).getHost() == null) {
            throw new IllegalArgumentException("URL has no host");
        }
        String decoded = URLDecoder.decode(url, StandardCharsets.UTF_8).toLowerCase(Locale.ROOT);
        return bannedWords.stream().anyMatch(decoded::contains);
    }

    private static ProducerRecord<byte[], byte[]> deadLetter(ConsumerRecord<byte[], byte[]> record, String error) {
        var outgoing = new ProducerRecord<>(
                KafkaLinks.DEAD_LETTER, null, record.key(), record.value(), record.headers()
        );
        String reason = error == null || error.isBlank() ? INVALID_EVENT : error;
        outgoing.headers().add(ERROR_HEADER, KafkaLinks.bytes(reason));
        return outgoing;
    }
}
