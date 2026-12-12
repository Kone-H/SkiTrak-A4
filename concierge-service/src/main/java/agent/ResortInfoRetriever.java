package agent;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.TimeoutException;

@FunctionalInterface
public interface ResortInfoRetriever {
    String CONTEXT_ATTRIBUTE = ResortInfoRetriever.class.getName();

    /**
     * Supplies relevant resort facts in relevance order. Implementations must support
     * concurrent callers and complete within the given timeout.
     */
    List<String> search(String question, OptionalInt resortId, Duration timeout)
            throws IOException, InterruptedException, TimeoutException;
}
