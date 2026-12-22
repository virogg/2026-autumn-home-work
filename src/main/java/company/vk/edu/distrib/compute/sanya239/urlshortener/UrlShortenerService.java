package company.vk.edu.distrib.compute.sanya239.urlshortener;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Objects;

import company.vk.edu.distrib.compute.sanya239.moderation.LinkModerationClient;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UrlShortenerService implements company.vk.edu.distrib.compute.urlshortener.UrlShortenerService {
    private static final Logger log = LoggerFactory.getLogger(UrlShortenerService.class);
    private static final Path DATA_DIRECTORY = Path.of(
            System.getProperty("java.io.tmpdir"), "sanya239-url-shortener"
    );

    private final int port;
    private HttpServer server;
    private company.vk.edu.distrib.compute.Dao<String> linksDao;
    private company.vk.edu.distrib.compute.Dao<String> accountsDao;
    private String kafkaBootstrapServers;
    private LinkModerationClient moderation;

    public UrlShortenerService(int port) {
        this.port = port;
    }

    @Override
    public void setLinksDao(company.vk.edu.distrib.compute.Dao<String> dao) {
        if (server != null) {
            throw new IllegalStateException("Service is already started or stopped");
        }
        linksDao = Objects.requireNonNull(dao);
    }

    @Override
    public void setKafkaBootstrapServers(String bootstrapServers) {
        if (server != null) {
            throw new IllegalStateException("Service is already started or stopped");
        }
        kafkaBootstrapServers = Objects.requireNonNull(bootstrapServers);
    }

    @Override
    public void start() {
        if (server != null) {
            throw new IllegalStateException("Service is already started");
        }
        try {
            accountsDao = new Dao(DATA_DIRECTORY.resolve("accounts").toString());
            if (linksDao == null) {
                linksDao = new Dao(DATA_DIRECTORY.resolve("links").toString());
            }
            server = HttpServer.create();
            server.bind(new InetSocketAddress("localhost", port), 0);
            startModeration();
            server.createContext("/", new HttpHandler(linksDao, accountsDao, moderation));
            server.start();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void startModeration() {
        if (kafkaBootstrapServers != null) {
            try {
                moderation = new LinkModerationClient(kafkaBootstrapServers, linksDao);
            } catch (KafkaException exception) {
                log.warn("Couldn't start Kafka moderation", exception);
            }
        }
    }

    @Override
    public void stop() {
        server.stop(0);
        try (var _ = accountsDao; var _ = linksDao; var _ = moderation) {
            // i would never have known that comments can fix "empty try" issue in Codacy
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
