package retrieval;

import agent.ResortInfoRetriever;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Keyword retriever over the resort-info corpus (src/main/resources/resort-info.json).
 *
 * The corpus is loaded and indexed once, in the constructor. After that every field is
 * read-only, so concurrent worker threads can call search() without locks.
 */
public final class KeywordResortInfoRetriever implements ResortInfoRetriever {
    public static final String DEFAULT_RESOURCE = "/resort-info.json";

    /** The agent keeps at most 3 snippets, so returning more would be wasted work. */
    static final int MAX_RESULTS = 3;
    /** The agent cuts each snippet at 500 characters; the corpus must fit under that. */
    static final int MAX_SNIPPET_CHARS = 500;

    // A word in the title or keywords says more about an entry than a word in its body.
    private static final int TITLE_WEIGHT = 2;
    private static final int KEYWORD_WEIGHT = 2;
    private static final int TEXT_WEIGHT = 1;

    private static final Pattern NON_WORD = Pattern.compile("[^a-z0-9]+");
    private static final Pattern NUMBER = Pattern.compile("\\d+");
    private static final Set<String> STOPWORDS = Set.of(
            "a", "an", "and", "are", "has", "have", "at", "be", "can", "do", "does", "for", "from", "how",
            "i", "in", "is", "it", "me", "my", "of", "on", "or", "should", "so", "that",
            "the", "this", "to", "today", "was", "what", "which", "who", "will", "with",
            "you", "your", "about", "tell", "please", "get", "go", "hit", "take");

    private final List<Entry> entries;
    /** term -> (entry index -> weight of that term in the entry). */
    private final Map<String, Map<Integer, Integer>> postings;
    /** term -> inverse document frequency; rarer terms count more. */
    private final Map<String, Double> idf;

    public KeywordResortInfoRetriever() {
        this(DEFAULT_RESOURCE);
    }

    public KeywordResortInfoRetriever(String resourcePath) {
        this(load(resourcePath));
    }

    KeywordResortInfoRetriever(List<Entry> corpus) {
        validate(corpus);
        this.entries = Collections.unmodifiableList(new ArrayList<>(corpus));

        Map<String, Map<Integer, Integer>> index = new HashMap<>();
        for (int i = 0; i < entries.size(); i++) {
            Entry entry = entries.get(i);
            addField(index, i, entry.title, TITLE_WEIGHT);
            addField(index, i, entry.keywords == null ? "" : String.join(" ", entry.keywords), KEYWORD_WEIGHT);
            addField(index, i, entry.text, TEXT_WEIGHT);
        }

        Map<String, Map<Integer, Integer>> frozenIndex = new HashMap<>();
        Map<String, Double> idfTable = new HashMap<>();
        int n = entries.size();
        for (Map.Entry<String, Map<Integer, Integer>> term : index.entrySet()) {
            frozenIndex.put(term.getKey(), Collections.unmodifiableMap(term.getValue()));
            idfTable.put(term.getKey(), Math.log(1.0 + (double) n / term.getValue().size()));
        }
        this.postings = Collections.unmodifiableMap(frozenIndex);
        this.idf = Collections.unmodifiableMap(idfTable);
    }

    @Override
    public List<String> search(String question, OptionalInt resortId, Duration timeout) throws TimeoutException {
        return rank(question, resortId, timeout).stream()
                .map(Entry::snippet)
                .collect(Collectors.toList());
    }

    /** Same as search(), but returns the entries so tests can check resortId and type. */
    List<Entry> rank(String question, OptionalInt resortId, Duration timeout) throws TimeoutException {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new TimeoutException("Resort info search had no time budget");
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        if (question == null || question.isBlank()) {
            return List.of();
        }

        // Each distinct query term counts once, even if the question repeats it.
        Set<String> queryTerms = new LinkedHashSet<>(tokenize(question));
        Map<Integer, Double> scores = new HashMap<>();
        for (String term : queryTerms) {
            if (System.nanoTime() > deadline) {
                throw new TimeoutException("Resort info search exceeded " + timeout.toMillis() + " ms");
            }
            Map<Integer, Integer> matches = postings.get(term);
            if (matches == null) {
                continue;
            }
            double termIdf = idf.get(term);
            for (Map.Entry<Integer, Integer> match : matches.entrySet()) {
                Entry entry = entries.get(match.getKey());
                if (!appliesTo(entry, resortId)) {
                    continue;
                }
                scores.merge(match.getKey(), match.getValue() * termIdf, Double::sum);
            }
        }

        Comparator<Map.Entry<Integer, Double>> byScore =
                Map.Entry.<Integer, Double>comparingByValue().reversed();
        // Ties: resort-specific facts before shared ones, then by id so the order is stable.
        Comparator<Map.Entry<Integer, Double>> order = byScore
                .thenComparing(e -> entries.get(e.getKey()).resortId == null ? 1 : 0)
                .thenComparing(e -> entries.get(e.getKey()).id);
        return scores.entrySet().stream()
                .sorted(order)
                .limit(MAX_RESULTS)
                .map(e -> entries.get(e.getKey()))
                .collect(Collectors.toList());
    }

    /** Number of entries in the corpus. */
    public int size() {
        return entries.size();
    }

    /**
     * Lowercases, splits on anything that is not a letter or digit, drops stopwords and
     * makes a simple singular form ("lifts" -> "lift"). A number is kept only joined to
     * the word before it ("lift 5" -> "lift5") so "5" alone does not match "5:00 pm".
     */
    static List<String> tokenize(String text) {
        List<String> tokens = new ArrayList<>();
        if (text == null) {
            return tokens;
        }
        String previousWord = null;
        for (String raw : NON_WORD.split(text.toLowerCase(Locale.ROOT))) {
            if (raw.isEmpty()) {
                continue;
            }
            if (NUMBER.matcher(raw).matches()) {
                if (previousWord != null) {
                    tokens.add(previousWord + raw);
                }
                previousWord = null;
                continue;
            }
            String word = singular(raw);
            previousWord = word;
            if (!STOPWORDS.contains(raw)) {
                tokens.add(word);
            }
        }
        return tokens;
    }

    private static String singular(String word) {
        if (word.length() > 3 && word.endsWith("s") && !word.endsWith("ss")) {
            return word.substring(0, word.length() - 1);
        }
        return word;
    }

    private static boolean appliesTo(Entry entry, OptionalInt resortId) {
        return resortId == null || resortId.isEmpty()
                || entry.resortId == null || entry.resortId == resortId.getAsInt();
    }

    private static void addField(Map<String, Map<Integer, Integer>> index, int entryIndex, String field, int weight) {
        // A term counts once per field, so repeating a word in the text does not inflate the score.
        for (String term : new HashSet<>(tokenize(field))) {
            index.computeIfAbsent(term, t -> new HashMap<>()).merge(entryIndex, weight, Integer::sum);
        }
    }

    private static List<Entry> load(String resourcePath) {
        InputStream in = KeywordResortInfoRetriever.class.getResourceAsStream(resourcePath);
        if (in == null) {
            throw new IllegalStateException("Resort info corpus not found on the classpath: " + resourcePath);
        }
        try (Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
            Entry[] parsed = new Gson().fromJson(reader, Entry[].class);
            if (parsed == null) {
                throw new IllegalStateException("Resort info corpus is empty: " + resourcePath);
            }
            return Arrays.asList(parsed);
        } catch (IOException | JsonParseException e) {
            throw new IllegalStateException("Could not read resort info corpus " + resourcePath, e);
        }
    }

    private static void validate(List<Entry> corpus) {
        if (corpus == null || corpus.isEmpty()) {
            throw new IllegalArgumentException("Resort info corpus has no entries");
        }
        Set<String> ids = new HashSet<>();
        for (Entry entry : corpus) {
            if (entry == null || isBlank(entry.id) || isBlank(entry.title) || isBlank(entry.text)) {
                throw new IllegalArgumentException("Every corpus entry needs an id, a title and a text");
            }
            if (!ids.add(entry.id)) {
                throw new IllegalArgumentException("Duplicate corpus entry id: " + entry.id);
            }
            if (entry.snippet().length() > MAX_SNIPPET_CHARS) {
                throw new IllegalArgumentException("Corpus entry " + entry.id + " is longer than "
                        + MAX_SNIPPET_CHARS + " characters and would be cut by the agent");
            }
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    /** One corpus entry. Field names match the JSON keys, so Gson fills them in. */
    static final class Entry {
        String id;
        Integer resortId;
        String type;
        String title;
        String text;
        List<String> keywords;

        Entry() {
        }

        Entry(String id, Integer resortId, String type, String title, String text, List<String> keywords) {
            this.id = id;
            this.resortId = resortId;
            this.type = type;
            this.title = title;
            this.text = text;
            this.keywords = keywords;
        }

        String snippet() {
            return title + ": " + text;
        }
    }
}