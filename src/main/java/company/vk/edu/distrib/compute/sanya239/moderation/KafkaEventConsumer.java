package company.vk.edu.distrib.compute.sanya239.moderation;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class KafkaEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);
    private static final Duration RETRY_DELAY = Duration.ofMillis(200);

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final Thread worker;
    private final AtomicBoolean stopping = new AtomicBoolean();

    KafkaEventConsumer(String bootstrapServers, String group, String topic, EventHandler handler) {
        consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1
        ), new ByteArrayDeserializer(), new ByteArrayDeserializer());
        worker = Thread.ofPlatform().name(group).unstarted(() -> consume(topic, handler));
    }

    void start() {
        worker.start();
    }

    void stop() {
        stopping.set(true);
        try {
            worker.join();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @SuppressWarnings("PMD.UseTryWithResources")
    private void consume(String topic, EventHandler handler) {
        try {
            consumer.subscribe(List.of(topic));
            while (!stopping.get()) {
                for (var record : consumer.poll(POLL_TIMEOUT)) {
                    process(record, handler);
                }
            }
        } catch (KafkaException exception) {
            log.warn("Consumer for {} stopped", topic, exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            consumer.close(CloseOptions.timeout(KafkaLinks.CLOSE_TIMEOUT));
        }
    }

    private void process(ConsumerRecord<byte[], byte[]> record, EventHandler handler) throws InterruptedException {
        try {
            handler.handle(record);
        } catch (IOException | KafkaException exception) {
            if (log.isWarnEnabled()) {
                log.warn("Couldn't process {} at offset {}", record.topic(), record.offset(), exception);
            }
            consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
            Thread.sleep(RETRY_DELAY);
            return;
        }
        try {
            consumer.commitSync(KafkaLinks.CLOSE_TIMEOUT);
        } catch (KafkaException exception) {
            if (log.isWarnEnabled()) {
                log.warn("Couldn't commit offset for {}", record.topic(), exception);
            }
        }
    }

    @FunctionalInterface
    interface EventHandler {
        void handle(ConsumerRecord<byte[], byte[]> record) throws IOException, InterruptedException;
    }
}
