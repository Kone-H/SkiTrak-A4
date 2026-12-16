package retrieval;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KeywordResortInfoRetrieverTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final OptionalInt RESORT_3 = OptionalInt.of(3);

    // Loads the real src/main/resources/resort-info.json, so these tests also check the corpus.
    private final KeywordResortInfoRetriever retriever = new KeywordResortInfoRetriever();

    @Test
    void namedLiftComesFirst() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("Tell me about lift 12", RESORT_3, TIMEOUT);

        assertEquals("r3-lift-12", results.get(0).id);
    }

    @Test
    void verticalQuestionFindsTheTallestLift() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("Which lift has the most vertical at resort 3?", RESORT_3, TIMEOUT);

        assertEquals("r3-lift-5", results.get(0).id);
    }

    @Test
    void beatMyFriendQuestionFindsTheVerticalTip() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results = retriever.rank(
                "Which lift should I hit next to beat my friend Sam?", RESORT_3, TIMEOUT);

        assertEquals("r3-tip-vertical", results.get(0).id);
    }

    @Test
    void hoursQuestionFindsTheResortHours() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("What time do the lifts close?", RESORT_3, TIMEOUT);

        assertEquals("r3-hours", results.get(0).id);
    }

    @Test
    void resortFilterKeepsOnlyThatResortAndSharedEntries() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("lift hours vertical", RESORT_3, TIMEOUT);

        assertFalse(results.isEmpty());
        for (KeywordResortInfoRetriever.Entry entry : results) {
            assertTrue(entry.resortId == null || entry.resortId == 3,
                    entry.id + " belongs to resort " + entry.resortId);
        }
    }

    @Test
    void sharedEntryIsReturnedForEveryResort() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("What does a black diamond trail rating mean?", RESORT_3, TIMEOUT);

        assertEquals("shared-difficulty", results.get(0).id);
    }

    @Test
    void withoutResortIdEveryResortCanMatch() throws Exception {
        List<KeywordResortInfoRetriever.Entry> results =
                retriever.rank("Timberline quad", OptionalInt.empty(), TIMEOUT);

        assertEquals("r1-lift-3", results.get(0).id);
    }

    @Test
    void returnsAtMostThreeSnippets() throws Exception {
        List<String> snippets = retriever.search("lift trail vertical hours", RESORT_3, TIMEOUT);

        assertTrue(snippets.size() <= KeywordResortInfoRetriever.MAX_RESULTS);
        for (String snippet : snippets) {
            assertTrue(snippet.length() <= KeywordResortInfoRetriever.MAX_SNIPPET_CHARS);
        }
    }

    @Test
    void unrelatedOrBlankQuestionReturnsEmptyList() throws Exception {
        assertTrue(retriever.search("xyzzy quantum", RESORT_3, TIMEOUT).isEmpty());
        assertTrue(retriever.search("   ", RESORT_3, TIMEOUT).isEmpty());
        assertTrue(retriever.search(null, RESORT_3, TIMEOUT).isEmpty());
    }

    @Test
    void noTimeBudgetThrowsTimeout() {
        assertThrows(TimeoutException.class, () -> retriever.search("lift", RESORT_3, Duration.ZERO));
    }

    @Test
    void numbersOnlyMatchWithTheWordBeforeThem() {
        assertEquals(List.of("lift", "lift5", "resort", "resort3"),
                KeywordResortInfoRetriever.tokenize("Lifts 5 at resort 3"));
    }

    @Test
    void invalidCorpusIsRejected() {
        KeywordResortInfoRetriever.Entry tooLong = new KeywordResortInfoRetriever.Entry(
                "long", 3, "lift", "Long", "x".repeat(600), List.of());
        KeywordResortInfoRetriever.Entry first = new KeywordResortInfoRetriever.Entry(
                "same", 3, "lift", "A", "text", List.of());
        KeywordResortInfoRetriever.Entry duplicate = new KeywordResortInfoRetriever.Entry(
                "same", 3, "lift", "B", "text", List.of());

        assertThrows(IllegalArgumentException.class, () -> new KeywordResortInfoRetriever(List.of(tooLong)));
        assertThrows(IllegalArgumentException.class,
                () -> new KeywordResortInfoRetriever(List.of(first, duplicate)));
        assertThrows(IllegalStateException.class, () -> new KeywordResortInfoRetriever("/missing.json"));
    }

    @Test
    void concurrentSearchesGetTheSameAnswer() throws Exception {
        List<String> expected = retriever.search("Which lift has the most vertical?", RESORT_3, TIMEOUT);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<List<String>>> futures = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                futures.add(pool.submit(
                        () -> retriever.search("Which lift has the most vertical?", RESORT_3, TIMEOUT)));
            }
            for (Future<List<String>> future : futures) {
                assertEquals(expected, future.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }
}