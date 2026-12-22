package company.vk.edu.distrib.compute.sanya239.moderation;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

import company.vk.edu.distrib.compute.moderation.ModerationDeadLetterTest;
import company.vk.edu.distrib.compute.moderation.ModerationService;
import company.vk.edu.distrib.compute.moderation.ModerationServiceFactoryTest;

@ModerationServiceFactoryTest
@ModerationDeadLetterTest
public class ModerationServiceFactory implements company.vk.edu.distrib.compute.moderation.ModerationServiceFactory {
    private static final String DICTIONARY = "/moderation/banned_words.txt";

    @Override
    public ModerationService create(String bootstrapServers) throws IOException {
        var resource = ModerationServiceFactory.class.getResourceAsStream(DICTIONARY);
        if (resource == null) {
            throw new IOException("Missing " + DICTIONARY);
        }
        try (var reader = new BufferedReader(new InputStreamReader(resource, StandardCharsets.UTF_8))) {
            var words = reader.lines()
                    .map(String::strip)
                    .filter(word -> !word.isEmpty())
                    .map(word -> word.toLowerCase(Locale.ROOT))
                    .toList();
            return new LinkModerationService(bootstrapServers, words);
        }
    }
}
