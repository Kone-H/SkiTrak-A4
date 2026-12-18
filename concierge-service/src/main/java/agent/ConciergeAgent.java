package agent;

import async.AsyncJobProcess;
import async.JobResult;
import async.JobResult.FallbackReason;
import async.JobResult.Usage;
import async.JobResult.Warning;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.annotations.SerializedName;
import resilience.CircuitBreaker;
import resilience.Fallback;
import resilience.ResilienceSupport;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class ConciergeAgent implements AsyncJobProcess.Agent {
    private static final Duration TOOL_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration JOB_TIMEOUT = Duration.ofSeconds(10);
    private static final int LEADERBOARD_LIMIT = 10;
    private static final int MAX_QUESTION_CHARS = 4000;
    private static final int RESORT_FACT_LIMIT = 3;
    private static final int MAX_RESORT_FACT_CHARS = 500;
    // Chinese terms for standings, ranking, "what place" and position.
    private static final Pattern LEADERBOARD_QUESTION = Pattern.compile(
            "(?i)\\b(?:leaderboard|rank|ranked|ranking|standing)\\b|\u6392\u884C|\u6392\u540D|\u7B2C\u51E0|\u540D\u6B21");
    // Chinese terms for trails, lifts, operating hours, open and closed.
    private static final Pattern RESORT_QUESTION = Pattern.compile(
            "(?i)\\b(?:lifts?|trails?|hours|open|closed)\\b|\u96EA\u9053|\u7F06\u8F66|\u8425\u4E1A|\u5F00\u653E|\u5173\u95ED");
    // The Chinese label means "ski resort". Both ID patterns accept a full-width colon.
    private static final Pattern RESORT_ID = Pattern.compile(
            "(?i)(?:\\bresort(?:\\s*id)?|\u96EA\u573A)\\s*[:#=\uFF1A]?\\s*(\\d+)");
    // In Chinese, the day number appears between the ordinal prefix and the word for "day".
    private static final Pattern DAY_ID = Pattern.compile(
            "(?i)(?:\\bday(?:\\s*id)?\\s*[:#=\uFF1A]?\\s*|\u7B2C\\s*(?=\\d+\\s*\u5929))(\\d+)");
    private static final String STATS_UNAVAILABLE = "Skiing stats are temporarily unavailable.";

    private final URI skiTrakBaseUrl;
    private final ResortInfoRetriever retriever;
    private final Gson gson = new Gson();
    private final DownstreamHttp http;
    private final MockLlmClient model;
    private final CircuitBreaker llmCircuitBreaker;
    private final CircuitBreaker statsCircuitBreaker;
    private final Fallback fallback;

    public ConciergeAgent() {
        this(null);
    }

    public ConciergeAgent(ResortInfoRetriever retriever) {
        this(retriever, new ResilienceSupport());
    }

    public ConciergeAgent(ResortInfoRetriever retriever, ResilienceSupport resilience) {
        this(URI.create(System.getenv().getOrDefault("SKITRAK_BASE_URL", "http://localhost:8080/ski-servlet")),
                URI.create(System.getenv().getOrDefault("MOCK_LLM_BASE_URL", "http://localhost:9000")),
                retriever, resilience);
    }

    public ConciergeAgent(URI skiTrakBaseUrl, URI mockLlmBaseUrl) {
        this(skiTrakBaseUrl, mockLlmBaseUrl, null);
    }

    public ConciergeAgent(URI skiTrakBaseUrl, URI mockLlmBaseUrl, ResortInfoRetriever retriever) {
        this(skiTrakBaseUrl, mockLlmBaseUrl, retriever, new ResilienceSupport());
    }

    public ConciergeAgent(URI skiTrakBaseUrl, URI mockLlmBaseUrl, ResortInfoRetriever retriever,
            ResilienceSupport resilience) {
        ResilienceSupport support = resilience == null ? new ResilienceSupport() : resilience;
        this.skiTrakBaseUrl = skiTrakBaseUrl;
        this.retriever = retriever;
        this.http = new DownstreamHttp(support.retryPolicy());
        this.llmCircuitBreaker = support.llmCircuitBreaker();
        this.statsCircuitBreaker = support.statsCircuitBreaker();
        this.fallback = support.fallback();
        this.model = new MockLlmClient(mockLlmBaseUrl, http);
    }

    @Override
    public String generateAnswer(String skierId, String question)
            throws IOException, InterruptedException, TimeoutException {
        return generateResult(skierId, question).getAnswer();
    }

    @Override
    public JobResult generateResult(String skierId, String question)
            throws IOException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + JOB_TIMEOUT.toNanos();
        if (question == null || question.isBlank() || question.length() > MAX_QUESTION_CHARS) {
            throw new IllegalArgumentException("question must contain 1 to " + MAX_QUESTION_CHARS + " characters");
        }
        int id = positiveId(skierId, "skierId");
        boolean statsDegraded = false;
        SkierStats stats = SkierStats.empty(id);
        if (!statsCircuitBreaker.allowRequest()) {
            statsDegraded = true;
        } else {
            try {
                SkierStats fetched = fetchStats(id, deadline);
                statsCircuitBreaker.recordSuccess();
                if (fetched != null) {
                    stats = fetched;
                }
            } catch (IOException | TimeoutException e) {
                statsCircuitBreaker.recordFailure();
                statsDegraded = true;
            }
        }
        boolean wantsLeaderboard = LEADERBOARD_QUESTION.matcher(question).find();
        boolean wantsResortInfo = RESORT_QUESTION.matcher(question).find();
        RequestContext context = new RequestContext(stats, question, deadline, statsDegraded);
        if (!statsDegraded && stats.perResortDay.isEmpty() && (!wantsResortInfo || retriever == null)) {
            return new JobResult(context.facts(), false, Usage.NONE);
        }
        if (wantsLeaderboard) {
            context.leaderboard();
        }
        if (wantsResortInfo) {
            context.resortInfo();
        }
        List<Warning> warnings = statsDegraded ? List.of(Warning.STATS_UNAVAILABLE) : List.of();
        if (!llmCircuitBreaker.allowRequest()) {
            return new JobResult(fallback.FallbackAnswer(context.facts()), true, Usage.NONE,
                    FallbackReason.LLM_CIRCUIT_OPEN, warnings);
        }

        List<String> offeredTools = new ArrayList<>();
        if (wantsLeaderboard) {
            offeredTools.add(MockLlmClient.LEADERBOARD);
        }
        if (wantsResortInfo && retriever != null) {
            offeredTools.add(MockLlmClient.RESORT_INFO);
        }
        offeredTools.add(MockLlmClient.STATS);
        if (!wantsLeaderboard) {
            offeredTools.add(MockLlmClient.LEADERBOARD);
        }
        if (!wantsResortInfo && retriever != null) {
            offeredTools.add(MockLlmClient.RESORT_INFO);
        }

        MockLlmClient.Answer answer = model.ask(question, context.facts(), offeredTools, context::run, deadline);
        if (answer.text == null) {
            llmCircuitBreaker.recordFailure();
            return new JobResult(fallback.FallbackAnswer(context.facts()), true, answer.usage,
                    answer.fallbackReason, warnings);
        }
        llmCircuitBreaker.recordSuccess();
        return new JobResult(answer.text + "\n\n" + context.facts(), false, answer.usage, null, warnings);
    }

    private static int positiveId(String value, String name) {
        try {
            int id = Integer.parseInt(value);
            if (id > 0) {
                return id;
            }
        } catch (NumberFormatException ignored) {
            // The SkiTrak APIs accept positive integer IDs.
        }
        throw new IllegalArgumentException(name + " must be a positive integer");
    }

    private SkierStats fetchStats(int skierId, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        HttpRequest request = HttpRequest.newBuilder(
                DownstreamHttp.endpoint(skiTrakBaseUrl, "/skiers/" + skierId + "/stats"))
                .GET()
                .build();
        HttpResponse<String> response;
        try {
            response = http.send(request, TOOL_TIMEOUT, deadline);
        } catch (TimeoutException e) {
            throw new TimeoutException("SkiTrak Stats API timed out");
        }
        if (response.statusCode() == 404) {
            return null;
        }
        DownstreamHttp.requireSuccess(response, "SkiTrak Stats API");

        SkierStats stats = gson.fromJson(response.body(), SkierStats.class);
        if (stats == null || stats.skierId != skierId || stats.perResortDay == null) {
            throw new IOException("SkiTrak Stats API returned invalid statistics");
        }
        return stats;
    }

    private static String summarizeStats(SkierStats stats) {
        if (stats.perResortDay.isEmpty()) {
            return "No skiing records were found for skier " + stats.skierId + ".";
        }
        int latestDay = stats.latestDay();
        long runs = 0;
        long vertical = 0;
        for (ResortDay day : stats.perResortDay) {
            if (day.dayID == latestDay) {
                runs += day.runs;
                vertical += day.vertical;
            }
        }
        return "Skier " + stats.skierId + ", latest recorded day (day " + latestDay + "): "
                + runs + " runs and " + vertical + " vertical feet."
                + "\nAcross all records: " + stats.totalRuns + " runs and "
                + stats.totalVertical + " vertical feet.";
    }

    private String leaderboardContext(SkierStats stats, String question, long deadline) throws InterruptedException {
        int dayId;
        int resortId;
        try {
            dayId = requestedId(DAY_ID, question, "dayId").orElse(stats.latestDay());
            if (dayId == 0) {
                return "Which day should I use for the leaderboard? Include the day ID, for example, day 2.";
            }
            OptionalInt resort = resortFor(stats, question, dayId);
            if (resort.isEmpty()) {
                return "Which resort should I use for the leaderboard on day " + dayId
                        + "? Include the resort ID, for example, resort 3.";
            }
            resortId = resort.getAsInt();
        } catch (IllegalArgumentException e) {
            return "Please give a positive numeric resort ID and day ID to check the leaderboard.";
        }

        String scope = "Leaderboard for resort " + resortId + ", day " + dayId;
        try {
            List<LeaderboardRow> rows = fetchLeaderboard(stats.skierId, resortId, dayId, deadline);
            if (rows.isEmpty()) {
                return scope + " has no entries.";
            }
            for (int i = 0; i < rows.size(); i++) {
                if (rows.get(i).skierId == stats.skierId) {
                    return scope + ": skier " + stats.skierId + " ranks " + (i + 1)
                            + " of " + rows.size() + " shown by vertical feet.";
                }
            }
            return scope + ": skier " + stats.skierId + " is outside the " + rows.size() + " entries shown.";
        } catch (IOException | TimeoutException | JsonParseException e) {
            return scope + " is temporarily unavailable.";
        }
    }

    private static OptionalInt requestedId(Pattern pattern, String question, String name) {
        Matcher matcher = pattern.matcher(question);
        return matcher.find() ? OptionalInt.of(positiveId(matcher.group(1), name)) : OptionalInt.empty();
    }

    private static OptionalInt resortFor(SkierStats stats, String question, int dayId) {
        OptionalInt requestedResort = requestedId(RESORT_ID, question, "resortId");
        if (requestedResort.isPresent()) {
            return requestedResort;
        }
        int[] resorts = stats.perResortDay.stream()
                .filter(day -> day.dayID == dayId)
                .mapToInt(day -> day.resortID)
                .distinct()
                .limit(2)
                .toArray();
        return resorts.length == 1 ? OptionalInt.of(resorts[0]) : OptionalInt.empty();
    }

    private List<LeaderboardRow> fetchLeaderboard(int skierId, int resortId, int dayId, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        String path = "/metrics?skierId=" + skierId + "&resortId=" + resortId
                + "&dayId=" + dayId + "&topN=" + LEADERBOARD_LIMIT;
        HttpRequest request = HttpRequest.newBuilder(DownstreamHttp.endpoint(skiTrakBaseUrl, path)).GET().build();
        HttpResponse<String> response = http.send(request, TOOL_TIMEOUT, deadline);
        DownstreamHttp.requireSuccess(response, "SkiTrak Metrics API");
        MetricsReport report = gson.fromJson(response.body(), MetricsReport.class);
        if (report == null || report.core == null || report.core.resortLeaderboard == null
                || report.core.resortLeaderboard.result == null) {
            throw new IOException("SkiTrak Metrics API returned no leaderboard result");
        }
        return report.core.resortLeaderboard.result;
    }

    private String fetchResortInfo(SkierStats stats, String question, long deadline) throws InterruptedException {
        if (retriever == null) {
            return "Resort information is unavailable.";
        }
        try {
            int dayId = requestedId(DAY_ID, question, "dayId").orElse(stats.latestDay());
            Duration remaining = DownstreamHttp.remaining(deadline);
            Duration timeout = remaining.compareTo(TOOL_TIMEOUT) < 0 ? remaining : TOOL_TIMEOUT;
            List<String> facts = retriever.search(question, resortFor(stats, question, dayId), timeout);
            String selected = facts.stream()
                    .filter(Objects::nonNull)
                    .map(String::strip)
                    .filter(fact -> !fact.isEmpty())
                    .limit(RESORT_FACT_LIMIT)
                    .map(fact -> fact.substring(0, Math.min(MAX_RESORT_FACT_CHARS, fact.length())))
                    .collect(Collectors.joining("\n"));
            return selected.isEmpty() ? "No matching resort information was found." : "Resort information:\n" + selected;
        } catch (IOException | TimeoutException | IllegalArgumentException e) {
            return "Resort information is unavailable.";
        }
    }

    private final class RequestContext {
        private final SkierStats stats;
        private final String question;
        private final long deadline;
        private final String summary;
        private String leaderboard;
        private String resortInfo;

        RequestContext(SkierStats stats, String question, long deadline, boolean statsDegraded) {
            this.stats = stats;
            this.question = question;
            this.deadline = deadline;
            this.summary = statsDegraded ? STATS_UNAVAILABLE : summarizeStats(stats);
        }

        String leaderboard() throws InterruptedException {
            if (leaderboard == null) {
                leaderboard = leaderboardContext(stats, question, deadline);
            }
            return leaderboard;
        }

        String resortInfo() throws InterruptedException {
            if (resortInfo == null) {
                resortInfo = fetchResortInfo(stats, question, deadline);
            }
            return resortInfo;
        }

        String run(String name) throws InterruptedException {
            switch (name) {
                case MockLlmClient.STATS:
                    return summary;
                case MockLlmClient.LEADERBOARD:
                    return leaderboard();
                case MockLlmClient.RESORT_INFO:
                    return resortInfo();
                default:
                    throw new IllegalArgumentException("Unsupported tool: " + name);
            }
        }

        String facts() {
            StringBuilder facts = new StringBuilder(summary);
            if (leaderboard != null) {
                facts.append("\n\n").append(leaderboard);
            }
            if (resortInfo != null) {
                facts.append("\n\n").append(resortInfo);
            }
            return facts.toString();
        }
    }

    private static final class SkierStats {
        int skierId;
        long totalRuns;
        long totalVertical;
        List<ResortDay> perResortDay;

        int latestDay() {
            return perResortDay.stream().mapToInt(day -> day.dayID).max().orElse(0);
        }

        static SkierStats empty(int skierId) {
            SkierStats stats = new SkierStats();
            stats.skierId = skierId;
            stats.perResortDay = List.of();
            return stats;
        }
    }

    private static final class ResortDay {
        int resortID;
        int dayID;
        int runs;
        int vertical;
    }

    private static final class MetricsReport {
        CoreQueries core;
    }

    private static final class CoreQueries {
        LeaderboardResult resortLeaderboard;
    }

    private static final class LeaderboardResult {
        List<LeaderboardRow> result;
    }

    private static final class LeaderboardRow {
        @SerializedName("skier_id")
        int skierId;
    }

}
