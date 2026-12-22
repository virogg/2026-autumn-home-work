package company.vk.edu.distrib.compute.sanya239.moderation;

import java.io.IOException;
import java.time.DateTimeException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import company.vk.edu.distrib.compute.Dao;
import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import company.vk.edu.distrib.compute.moderation.ModerationResultEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class LinkModerationClient implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(LinkModerationClient.class);
    private static final String GROUP = "sanya239-shortener";
    private static final int QUEUE_CAPACITY = 256;

    private final Dao<String> links;
    private final KafkaProducer<byte[], byte[]> producer;
    private final KafkaEventConsumer consumer;
    private final ThreadPoolExecutor publisher = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(QUEUE_CAPACITY)
    );

    public LinkModerationClient(String bootstrapServers, Dao<String> links) {
        this.links = links;
        producer = KafkaLinks.producer(bootstrapServers);
        try {
            consumer = new KafkaEventConsumer(bootstrapServers, GROUP, KafkaLinks.MODERATED, this::applyResult);
            consumer.start();
        } catch (RuntimeException exception) {
            producer.close(KafkaLinks.CLOSE_TIMEOUT);
            throw exception;
        }
    }

    public void publish(LinkCreatedEvent event) {
        try {
            publisher.execute(() -> send(event));
        } catch (RejectedExecutionException exception) {
            if (log.isWarnEnabled()) {
                log.warn("Moderation queue unavailable for link {}", event.id(), exception);
            }
        }
    }

    private void send(LinkCreatedEvent event) {
        var record = new ProducerRecord<>(
                KafkaLinks.CREATED, KafkaLinks.bytes(event.id()), KafkaLinks.encodeCreated(event)
        );
        try {
            producer.send(record, (metadata, error) -> {
                if (error != null && log.isWarnEnabled()) {
                    log.warn("Couldn't publish link {}", event.id(), error);
                }
            });
        } catch (KafkaException exception) {
            if (log.isWarnEnabled()) {
                log.warn("Couldn't publish link {}", event.id(), exception);
            }
        }
    }

    private void applyResult(ConsumerRecord<byte[], byte[]> record) throws IOException {
        ModerationResultEvent result;
        try {
            result = KafkaLinks.decodeResult(record.key(), record.value());
        } catch (IllegalArgumentException | DateTimeException exception) {
            if (log.isWarnEnabled()) {
                log.warn("Invalid moderation result at offset {}", record.offset(), exception);
            }
            return;
        }
        if (!result.passed()) {
            links.delete(result.id());
        }
    }

    @Override
    @SuppressWarnings("PMD.UseTryWithResources")
    public void close() {
        publisher.shutdown();
        try {
            if (!publisher.awaitTermination(KafkaLinks.CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                publisher.shutdownNow();
            }
        } catch (InterruptedException exception) {
            publisher.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            try {
                producer.close(KafkaLinks.CLOSE_TIMEOUT);
            } finally {
                consumer.stop();
            }
        }
    }
}
