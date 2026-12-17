package agent;

import async.AsyncJobProcess;
import async.JobRecord;
import async.JobResult;
import async.JobRunnable;
import async.JobStatus;
import com.google.gson.Gson;
import resilience.CircuitBreaker;
import resilience.Fallback;
import resilience.ResilienceSupport;
import resilience.RetryPolicy;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConciergeAgentTest {
    private static final String STATS = "{\"skierId\":77,\"totalRuns\":4,\"totalVertical\":1800,"
            + "\"perResortDay\":[{\"resortID\":3,\"dayID\":2,\"runs\":3,\"vertical\":1500},"
            + "{\"resortID\":5,\"dayID\":1,\"runs\":1,\"vertical\":300}]}";
    private static final String LEADERBOARD = "{\"core\":{\"resortLeaderboard\":"
            + "{\"result\":[{\"skier_id\":45},{\"skier_id\":77}]}}}";
    private static final String USAGE = ",\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":5,"
            + "\"estimated_cost_usd\":0.00024}}";

    private final List<String> statsCalls = new CopyOnWriteArrayList<>();
    private final List<String> leaderboardCalls = new CopyOnWriteArrayList<>();
    private final List<JsonObject> modelCalls = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private URI baseUrl;
    private volatile String modelTool;
    private volatile boolean repeatTool;
    private volatile int finalStatus = 200;
    private volatile int statsStatus = 200;
    private volatile CountDownLatch blockedModelResponse;

    @BeforeEach
    void startUpstreams() throws IOException {
        statsStatus = 200;
        finalStatus = 200;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        baseUrl = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        server.createContext("/skiers/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            statsCalls.add(path);
            if (statsStatus != 200) {
                send(exchange, statsStatus, "{}");
                return;
            }
            send(exchange, path.equals("/skiers/77/stats") ? 200 : 404, STATS);
        });
        server.createContext("/metrics", exchange -> {
            leaderboardCalls.add(exchange.getRequestURI().getQuery());
            send(exchange, 200, LEADERBOARD);
        });
        server.createContext("/v1/chat/completions", this::respondToModel);
        server.start();
    }

    @AfterEach
    void stopUpstreams() {
        if (blockedModelResponse != null) {
            blockedModelResponse.countDown();
        }
        server.stop(0);
    }

    @Test
    void usesTheJobsSkierAndReturnsToolResultsWithCombinedUsage() throws Exception {
        modelTool = "get_skier_stats";
        JobResult result = agent().generateResult("77", "How did I do?");

        assertFalse(result.isFallback());
        assertEquals(List.of("/skiers/77/stats"), statsCalls);
        assertEquals(2, modelCalls.size());
        JsonObject tool = lastToolMessage();
        assertEquals("call_123", tool.get("tool_call_id").getAsString());
        assertTrue(tool.get("content").getAsString().contains("Skier 77"));
        assertTrue(tool.get("content").getAsString().contains("3 runs and 1500 vertical feet"));
        assertFalse(modelCalls.get(1).has("tools"));
        assertEquals(50, result.getUsage().getTotalTokens());
        assertEquals(new BigDecimal("0.00048"), result.getUsage().getEstimatedCostUsd());
        assertEquals(2, result.getUsage().getResponsesWithUsage());
    }

    @Test
    void modelCanRequestLeaderboardAndExistingLeaderboardIsReused() throws Exception {
        modelTool = "get_resort_leaderboard";
        ConciergeAgent agent = agent();
        JobResult implicit = agent.generateResult("77", "How do I compare with other skiers?");

        assertTrue(implicit.getAnswer().contains("ranks 2 of 2"));
        assertTrue(lastToolMessage().get("content").getAsString().contains("ranks 2 of 2"));
        assertEquals(List.of("skierId=77&resortId=3&dayId=2&topN=10"), leaderboardCalls);

        JobResult explicit = agent.generateResult("77", "What is my ranking?");
        assertTrue(explicit.getAnswer().contains("ranks 2 of 2"));
        assertEquals(2, leaderboardCalls.size(), "one leaderboard read per job");
    }

    @Test
    void retrievalUsesOnlyTheRelevantBoundedSnippetsAndReusesThemForTools() throws Exception {
        modelTool = "search_resort_info";
        AtomicInteger searches = new AtomicInteger();
        ResortInfoRetriever retriever = (question, resortId, timeout) -> {
            searches.incrementAndGet();
            assertEquals("Which lift is open at resort 3?", question);
            assertEquals(OptionalInt.of(3), resortId);
            assertTrue(timeout.compareTo(Duration.ofSeconds(2)) <= 0);
            return List.of("Main Lift is open until 4.", "x".repeat(500) + "TRUNCATED",
                    "Summit lift is closed.", "FOURTH ENTRY");
        };

        JobResult result = new ConciergeAgent(baseUrl, baseUrl, retriever)
                .generateResult("77", "Which lift is open at resort 3?");

        assertEquals(1, searches.get());
        String facts = lastToolMessage().get("content").getAsString();
        assertTrue(facts.contains("Main Lift is open until 4."));
        assertTrue(facts.contains("Summit lift is closed."));
        assertFalse(facts.contains("TRUNCATED"));
        assertFalse(facts.contains("FOURTH ENTRY"));
        assertTrue(result.getAnswer().contains("Main Lift is open until 4."));
    }

    @Test
    void repeatedModelToolRequestFallsBackAfterOneRoundAndRetainsUsage() throws Exception {
        modelTool = "get_skier_stats";
        repeatTool = true;
        JobResult result = agent().generateResult("77", "How did I do?");

        assertTrue(result.isFallback());
        assertEquals(2, modelCalls.size());
        assertEquals(2, result.getUsage().getResponsesWithUsage());
        assertTrue(result.getAnswer().contains("3 runs and 1500 vertical feet"));
    }

    @Test
    void resortQuestionCanBeAnsweredForASkierWithoutRideRecords() throws Exception {
        modelTool = "search_resort_info";
        ResortInfoRetriever retriever = (question, resortId, timeout) -> {
            assertEquals(OptionalInt.of(3), resortId);
            return List.of("The resort closes at 4.");
        };
        JobResult result = new ConciergeAgent(baseUrl, baseUrl, retriever)
                .generateResult("99", "What are the hours at resort 3?");

        JobRecord job = new JobRecord("job-no-rides");
        job.setRunning();
        job.setSucceededWithDetails(result);
        assertFalse(new Gson().toJsonTree(job).getAsJsonObject().has("warnings"));
        assertFalse(result.isFallback());
        assertTrue(result.getAnswer().contains("The resort closes at 4."));
        assertEquals(2, modelCalls.size());
    }

    @Test
    void throttledFollowUpPreservesFirstResponseUsageInTheJob() {
        modelTool = "get_skier_stats";
        finalStatus = 429;
        JobRecord job = new JobRecord("job-77");
        new JobRunnable(job, "77", "How did I do?", agent()).run();

        JsonObject result = new Gson().toJsonTree(job).getAsJsonObject();
        assertEquals("SUCCEEDED", result.get("status").getAsString());
        assertTrue(result.get("fallback").getAsBoolean());
        assertEquals("LLM_HTTP_ERROR", result.get("fallbackReason").getAsString());
        assertTrue(result.get("result").getAsString().contains("3 runs"));
        assertEquals(25, result.getAsJsonObject("usage").get("totalTokens").getAsLong());
        assertEquals(2, modelCalls.size(), "Retry-After exceeds the budget for retrying");
    }

    @Test
    void timedOutModelReturnsFallbackReasonAndKeepsStats() {
        blockedModelResponse = new CountDownLatch(1);
        JobRecord job = new JobRecord("job-model-timeout");
        new JobRunnable(job, "77", "How did I do?", agent()).run();

        JsonObject result = new Gson().toJsonTree(job).getAsJsonObject();
        assertEquals("SUCCEEDED", result.get("status").getAsString());
        assertTrue(result.get("fallback").getAsBoolean());
        assertEquals("LLM_TIMEOUT", result.get("fallbackReason").getAsString());
        assertFalse(result.has("warnings"));
        assertTrue(result.get("result").getAsString().contains("3 runs"));
        assertEquals(1, modelCalls.size(), "The model request reached the server");
    }

    @Test
    void simpleWorkerAgentCanStillReturnAString() {
        AsyncJobProcess.Agent fake = (skier, question) -> "Test answer";
        JobRecord job = new JobRecord("fake-job");
        new JobRunnable(job, "77", "How did I do?", fake).run();

        assertEquals(JobStatus.SUCCEEDED, job.getStatus());
        assertEquals("Test answer", job.getResult());
    }

    @Test
    void jobWorkerContinuesWithLlmWhenStatsApiKeepsFailing() {
        statsStatus = 500;
        ResilienceSupport support = new ResilienceSupport();
        JobRecord job = new JobRecord("job-stats-down");
        new JobRunnable(job, "77", "How did I do?", new ConciergeAgent(baseUrl, baseUrl, null, support), support)
                .run();

        JsonObject result = new Gson().toJsonTree(job).getAsJsonObject();
        assertEquals("SUCCEEDED", result.get("status").getAsString());
        assertFalse(result.get("fallback").getAsBoolean());
        assertFalse(result.has("fallbackReason"));
        assertEquals(JsonParser.parseString("[\"STATS_UNAVAILABLE\"]"), result.getAsJsonArray("warnings"));
        assertTrue(result.get("result").getAsString().contains("Skiing stats are temporarily unavailable."));
        assertTrue(statsCalls.size() >= 2, "RetryPolicy should retry HTTP 5xx");
        assertEquals(1, modelCalls.size(), "Healthy Mock LLM should still be called");
    }

    @Test
    void statsFailureAndModelTimeoutReportBothWarningAndFallbackReason() {
        statsStatus = 500;
        blockedModelResponse = new CountDownLatch(1);
        JobRecord job = new JobRecord("job-stats-down-and-model-timeout");
        new JobRunnable(job, "77", "How did I do?", agent()).run();

        JsonObject result = new Gson().toJsonTree(job).getAsJsonObject();
        assertEquals("SUCCEEDED", result.get("status").getAsString());
        assertTrue(result.get("fallback").getAsBoolean());
        assertEquals("LLM_TIMEOUT", result.get("fallbackReason").getAsString());
        assertEquals(JsonParser.parseString("[\"STATS_UNAVAILABLE\"]"), result.getAsJsonArray("warnings"));
        assertTrue(result.get("result").getAsString().contains("Skiing stats are temporarily unavailable."));
        assertEquals(1, modelCalls.size(), "The model request reached the server");
    }

    @Test
    void openStatsCircuitAddsWarningWithoutSkippingModel() {
        CircuitBreaker statsBreaker = new CircuitBreaker(1, 60_000);
        statsBreaker.recordFailure();
        ResilienceSupport support = new ResilienceSupport(
                new CircuitBreaker(1, 60_000), statsBreaker, new Fallback(), new RetryPolicy(2, 200));
        ConciergeAgent agent = new ConciergeAgent(baseUrl, baseUrl, null, support);
        JobRecord job = new JobRecord("job-stats-circuit-open");
        new JobRunnable(job, "77", "How did I do?", agent, support).run();

        JsonObject result = new Gson().toJsonTree(job).getAsJsonObject();
        assertFalse(result.get("fallback").getAsBoolean());
        assertFalse(result.has("fallbackReason"));
        assertEquals(JsonParser.parseString("[\"STATS_UNAVAILABLE\"]"), result.getAsJsonArray("warnings"));
        assertTrue(statsCalls.isEmpty(), "Open Stats circuit skips the Stats API");
        assertEquals(1, modelCalls.size(), "Healthy Mock LLM should still be called");
    }

    @Test
    void jobWorkerKeepsValidationErrorsFailed() {
        AsyncJobProcess.Agent invalid = (skier, question) -> {
            throw new IllegalArgumentException("question must contain 1 to 4000 characters");
        };
        JobRecord job = new JobRecord("job-bad-input");
        new JobRunnable(job, "77", " ", invalid).run();

        assertEquals(JobStatus.FAILED, job.getStatus());
        assertTrue(job.getErrorMessage().contains("question must contain"));
    }

    @Test
    void sharedCircuitBreakerOpensAcrossJobsAndSkipsTheModel() throws Exception {
        ResilienceSupport support = new ResilienceSupport(
                new CircuitBreaker(1, 60_000), new Fallback(), new RetryPolicy(2, 200));
        ConciergeAgent agent = new ConciergeAgent(baseUrl, baseUrl, null, support);
        modelTool = "get_skier_stats";
        repeatTool = true;

        JobRecord first = new JobRecord("job-open-1");
        new JobRunnable(first, "77", "How did I do?", agent, support).run();
        JsonObject firstResult = new Gson().toJsonTree(first).getAsJsonObject();
        assertTrue(firstResult.get("fallback").getAsBoolean());
        assertFalse(firstResult.has("fallbackReason"), "An invalid model response is not an HTTP error");
        int modelCallsAfterFailure = modelCalls.size();
        assertTrue(modelCallsAfterFailure >= 1);

        JobRecord second = new JobRecord("job-open-2");
        new JobRunnable(second, "77", "How did I do?", agent, support).run();
        JsonObject result = new Gson().toJsonTree(second).getAsJsonObject();
        assertEquals("SUCCEEDED", result.get("status").getAsString());
        assertTrue(result.get("fallback").getAsBoolean());
        assertEquals("LLM_CIRCUIT_OPEN", result.get("fallbackReason").getAsString());
        assertEquals(modelCallsAfterFailure, modelCalls.size(), "open breaker skips the model");
    }

    private ConciergeAgent agent() {
        return new ConciergeAgent(baseUrl, baseUrl);
    }

    private JsonObject lastToolMessage() {
        JsonArray messages = modelCalls.get(modelCalls.size() - 1).getAsJsonArray("messages");
        return messages.get(messages.size() - 1).getAsJsonObject();
    }

    private void respondToModel(HttpExchange exchange) throws IOException {
        JsonObject request = JsonParser.parseString(
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject();
        modelCalls.add(request);
        if (blockedModelResponse != null) {
            try {
                blockedModelResponse.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
            return;
        }
        if (modelTool != null && (request.has("tools") || repeatTool)) {
            String call = "{\"choices\":[{\"message\":{\"tool_calls\":[{\"id\":\"call_123\","
                    + "\"type\":\"function\",\"function\":{\"name\":\"" + modelTool
                    + "\",\"arguments\":\"{\\\"skierID\\\":12345}\"}}]}}]" + USAGE;
            send(exchange, 200, call);
        } else if (finalStatus == 429) {
            exchange.getResponseHeaders().set("Retry-After", "5");
            send(exchange, finalStatus, "{}");
        } else {
            send(exchange, 200, "{\"choices\":[{\"message\":{\"content\":\"Model answer\"}}]" + USAGE);
        }
    }

    private static void send(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var body = exchange.getResponseBody()) {
            body.write(bytes);
        }
    }
}
