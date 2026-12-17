package agent;

import async.AsyncJobProcess;
import async.JobResult;
import async.JobResult.FallbackReason;
import async.JobResult.Usage;
import async.JobResult.Warning;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import metrics.CacheStats;
import resilience.CircuitBreaker;
import resilience.ResilienceSupport;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Member 4 (Task B): end-of-day recap agent.
 *
 * Runs as an async job, like the concierge. The job's second field (the "question" in
 * AsyncJobProcess) carries the day: a positive day ID, or "latest" for the skier's most
 * recent day. It reads the SkiTrak Stats API, looks the favorite lift up in the resort
 * corpus, and asks the Mock LLM for a short narrative through MockLlmClient.ask().
 *
 * Resilience reuses the shared ResilienceSupport: the same Stats API and LLM circuit
 * breakers as the concierge, and the same retry policy. When the model is skipped or
 * fails, the job still succeeds with a "stats only, no narrative" recap (fallback=true).
 *
 * Recaps are cached by (skierId, dayId): asking again for the same day returns the stored
 * recap without a second LLM call, so a retried or repeated request is not charged twice.
 */
public final class DailyRecapAgent implements AsyncJobProcess.Agent, CacheStats {
    public static final String LATEST_DAY = "latest";
    static final int CACHE_LIMIT = 10_000;
    private static final Duration STATS_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration RETRIEVAL_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration JOB_TIMEOUT = Duration.ofSeconds(10);
    private static final String RECAP_INSTRUCTION = "Write a short, friendly end-of-day recap for this skier "
            + "in two or three sentences. Use only the facts below.";

    private final URI skiTrakBaseUrl;
    private final ResortInfoRetriever retriever;
    private final DownstreamHttp http;
    private final MockLlmClient model;
    private final CircuitBreaker statsCircuitBreaker;
    private final CircuitBreaker llmCircuitBreaker;
    private final Gson gson = new Gson();
    private final Map<String, String> cache = Collections.synchronizedMap(
            new LinkedHashMap<String, String>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > CACHE_LIMIT;
                }
            });
    private final AtomicLong cacheHits = new AtomicLong();
    private final AtomicLong cacheMisses = new AtomicLong();

    public DailyRecapAgent(ResortInfoRetriever retriever, ResilienceSupport resilience) {
        this(URI.create(System.getenv().getOrDefault("SKITRAK_BASE_URL", "http://localhost:8080/ski-servlet")),
                URI.create(System.getenv().getOrDefault("MOCK_LLM_BASE_URL", "http://localhost:9000")),
                retriever, resilience);
    }

    public DailyRecapAgent(URI skiTrakBaseUrl, URI mockLlmBaseUrl, ResortInfoRetriever retriever,
                           ResilienceSupport resilience) {
        ResilienceSupport support = resilience == null ? new ResilienceSupport() : resilience;
        this.skiTrakBaseUrl = skiTrakBaseUrl;
        this.retriever = retriever;
        this.http = new DownstreamHttp(support.retryPolicy());
        this.model = new MockLlmClient(mockLlmBaseUrl, http);
        this.statsCircuitBreaker = support.statsCircuitBreaker();
        this.llmCircuitBreaker = support.llmCircuitBreaker();
    }

    @Override
    public String generateAnswer(String skierId, String day) throws Exception {
        return generateResult(skierId, day).getAnswer();
    }

    @Override
    public JobResult generateResult(String skierId, String day) throws InterruptedException {
        long deadline = System.nanoTime() + JOB_TIMEOUT.toNanos();
        int id = positiveId(skierId, "skierId");
        OptionalInt requestedDay = parseDay(day);

        // A specific day can be answered from the cache before any downstream call.
        if (requestedDay.isPresent()) {
            String cached = cache.get(cacheKey(id, requestedDay.getAsInt()));
            if (cached != null) {
                cacheHits.incrementAndGet();
                return new JobResult(cached, false, Usage.NONE);
            }
        }

        Stats stats;
        if (!statsCircuitBreaker.allowRequest()) {
            return statsUnavailable(id);
        }
        try {
            stats = fetchStats(id, deadline);
            statsCircuitBreaker.recordSuccess();
        } catch (IOException | TimeoutException | JsonParseException e) {
            statsCircuitBreaker.recordFailure();
            return statsUnavailable(id);
        }
        if (stats == null || stats.perResortDay == null || stats.perResortDay.isEmpty()) {
            return new JobResult("No skiing records were found for skier " + id + ".", false, Usage.NONE);
        }

        int dayId = requestedDay.isPresent() ? requestedDay.getAsInt() : stats.latestDay();
        String key = cacheKey(id, dayId);
        String cached = cache.get(key);
        if (cached != null) {
            cacheHits.incrementAndGet();
            return new JobResult(cached, false, Usage.NONE);
        }
        cacheMisses.incrementAndGet();

        DaySummary summary = DaySummary.of(stats, dayId);
        if (summary == null) {
            return new JobResult("No skiing records were found for skier " + id + " on day " + dayId + ".",
                    false, Usage.NONE);
        }
        String liftSnippet = favoriteLiftSnippet(summary, deadline);
        String facts = facts(id, summary, stats, liftSnippet);
        String statsOnly = statsOnlyRecap(summary, liftSnippet);

        if (!llmCircuitBreaker.allowRequest()) {
            return fallback(statsOnly, facts, Usage.NONE, FallbackReason.LLM_CIRCUIT_OPEN);
        }
        MockLlmClient.Answer answer = model.ask(RECAP_INSTRUCTION, facts, List.of(),
                name -> "No tools are available for daily recaps.", deadline);
        if (answer.text == null) {
            llmCircuitBreaker.recordFailure();
            return fallback(statsOnly, facts, answer.usage, answer.fallbackReason);
        }
        llmCircuitBreaker.recordSuccess();
        String recap = answer.text + "\n\n" + statsOnly + "\n\n" + facts;
        cache.put(key, recap);
        return new JobResult(recap, false, answer.usage);
    }

    /** Recaps served from the cache (no Stats API or LLM cost for a specific day). */
    @Override
    public long getCacheHits() {
        return cacheHits.get();
    }

    /** Recaps that had to be generated. */
    @Override
    public long getCacheMisses() {
        return cacheMisses.get();
    }

    @Override
    public int getCacheSize() {
        return cache.size();
    }

    @Override
    public void resetCacheCounters() {
        cacheHits.set(0);
        cacheMisses.set(0);
    }

    private static JobResult fallback(String statsOnly, String facts, Usage usage, FallbackReason reason) {
        String text = "The recap narrative is temporarily unavailable. Here is your summary:\n"
                + statsOnly + "\n\n" + facts;
        return new JobResult(text, true, usage == null ? Usage.NONE : usage, reason, List.of());
    }

    private static JobResult statsUnavailable(int skierId) {
        return new JobResult("Your daily recap is temporarily unavailable because skiing stats for skier "
                + skierId + " could not be loaded. Please try again later.",
                false, Usage.NONE, null, List.of(Warning.STATS_UNAVAILABLE));
    }

    private Stats fetchStats(int skierId, long deadline) throws IOException, InterruptedException, TimeoutException {
        HttpRequest request = HttpRequest.newBuilder(
                DownstreamHttp.endpoint(skiTrakBaseUrl, "/skiers/" + skierId + "/stats")).GET().build();
        HttpResponse<String> response = http.send(request, STATS_TIMEOUT, deadline);
        if (response.statusCode() == 404) {
            return null;
        }
        DownstreamHttp.requireSuccess(response, "SkiTrak Stats API");
        Stats stats = gson.fromJson(response.body(), Stats.class);
        if (stats == null || stats.skierId != skierId || stats.perResortDay == null) {
            throw new IOException("SkiTrak Stats API returned invalid statistics");
        }
        return stats;
    }

    /** Asks the resort corpus about the favorite lift; the recap still works without it. */
    private String favoriteLiftSnippet(DaySummary summary, long deadline) throws InterruptedException {
        if (retriever == null || summary.favoriteLift <= 0) {
            return null;
        }
        try {
            Duration remaining = DownstreamHttp.remaining(deadline);
            Duration timeout = remaining.compareTo(RETRIEVAL_TIMEOUT) < 0 ? remaining : RETRIEVAL_TIMEOUT;
            List<String> snippets = retriever.search("lift " + summary.favoriteLift,
                    OptionalInt.of(summary.favoriteLiftResort), timeout);
            String prefix = "Lift " + summary.favoriteLift + " ";
            for (String snippet : snippets) {
                if (snippet != null && snippet.startsWith(prefix)) {
                    return snippet;
                }
            }
        } catch (IOException | TimeoutException | RuntimeException e) {
            // Retrieval is optional context for a recap.
        }
        return null;
    }

    /** "Lift 5 - Summit Express (resort 3): ..." becomes "Lift 5 (Summit Express)". */
    static String liftLabel(int lift, String snippet) {
        String plain = "Lift " + lift;
        String prefix = plain + " - ";
        if (snippet == null || !snippet.startsWith(prefix)) {
            return plain;
        }
        int end = snippet.indexOf(" (", prefix.length());
        int colon = snippet.indexOf(':', prefix.length());
        if (end < 0 || (colon >= 0 && colon < end)) {
            end = colon;
        }
        return end > prefix.length() ? plain + " (" + snippet.substring(prefix.length(), end) + ")" : plain;
    }

    static String statsOnlyRecap(DaySummary summary, String liftSnippet) {
        StringBuilder text = new StringBuilder()
                .append("You skied ").append(String.format("%,d", summary.vertical))
                .append(" vertical feet across ").append(summary.runs)
                .append(summary.runs == 1 ? " run" : " runs")
                .append(" on day ").append(summary.dayId);
        if (summary.favoriteLift > 0) {
            text.append("; your favorite lift was ").append(liftLabel(summary.favoriteLift, liftSnippet));
        }
        return text.append('.').toString();
    }

    private static String facts(int skierId, DaySummary summary, Stats stats, String liftSnippet) {
        StringBuilder facts = new StringBuilder("Daily recap facts for skier ").append(skierId).append(":\n")
                .append("- Day ").append(summary.dayId).append(": ").append(summary.runs).append(" runs, ")
                .append(summary.vertical).append(" vertical feet at resort ").append(summary.resorts).append(".\n");
        if (summary.favoriteLift > 0) {
            facts.append("- Favorite lift (ridden most that day): ")
                    .append(liftLabel(summary.favoriteLift, liftSnippet)).append(".\n");
        }
        facts.append("- All recorded days: ").append(stats.totalRuns).append(" runs, ")
                .append(stats.totalVertical).append(" vertical feet.");
        if (liftSnippet != null) {
            facts.append("\n- Lift information: ").append(liftSnippet);
        }
        return facts.toString();
    }

    private static String cacheKey(int skierId, int dayId) {
        return skierId + ":" + dayId;
    }

    private static int positiveId(String value, String name) {
        try {
            int id = Integer.parseInt(value == null ? "" : value.trim());
            if (id > 0) {
                return id;
            }
        } catch (NumberFormatException ignored) {
            // fall through
        }
        throw new IllegalArgumentException(name + " must be a positive integer");
    }

    private static OptionalInt parseDay(String day) {
        if (day == null || day.isBlank() || LATEST_DAY.equalsIgnoreCase(day.trim())) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(positiveId(day, "dayId"));
    }

    /** The day being recapped, added up across the resorts skied that day. */
    static final class DaySummary {
        int dayId;
        long runs;
        long vertical;
        String resorts;
        int favoriteLift;
        int favoriteLiftResort;

        static DaySummary of(Stats stats, int dayId) {
            DaySummary summary = null;
            int bestRuns = -1;
            StringBuilder resorts = new StringBuilder();
            for (ResortDay day : stats.perResortDay) {
                if (day == null || day.dayID != dayId) {
                    continue;
                }
                if (summary == null) {
                    summary = new DaySummary();
                    summary.dayId = dayId;
                }
                summary.runs += day.runs;
                summary.vertical += day.vertical;
                if (resorts.length() > 0) {
                    resorts.append(", ");
                }
                resorts.append(day.resortID);
                // With several resorts that day, the favorite lift comes from the busiest one.
                if (day.runs > bestRuns) {
                    bestRuns = day.runs;
                    summary.favoriteLift = day.favoriteLift;
                    summary.favoriteLiftResort = day.resortID;
                }
            }
            if (summary != null) {
                summary.resorts = resorts.toString();
            }
            return summary;
        }
    }

    /** JSON of GET /skiers/{id}/stats; field names match server-v3's SkierStats. */
    static final class Stats {
        int skierId;
        long totalRuns;
        long totalVertical;
        List<ResortDay> perResortDay;

        int latestDay() {
            return perResortDay.stream().filter(java.util.Objects::nonNull)
                    .mapToInt(day -> day.dayID).max().orElse(0);
        }
    }

    static final class ResortDay {
        int resortID;
        int dayID;
        int runs;
        int vertical;
        int favoriteLift;
    }
}
