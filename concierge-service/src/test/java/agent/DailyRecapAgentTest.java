package agent;

import async.JobResult;
import async.JobResult.FallbackReason;
import async.JobResult.Warning;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import resilience.CircuitBreaker;
import resilience.Fallback;
import resilience.ResilienceSupport;
import resilience.RetryPolicy;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DailyRecapAgentTest {
    /** Skier 77: day 1 at resort 3 (20 runs, favorite lift 5) and day 2 at two resorts. */
    private static final String STATS = "{\"skierId\":77,\"totalRuns\":32,\"totalVertical\":9558,"
            + "\"perResortDay\":["
            + "{\"resortID\":3,\"dayID\":1,\"runs\":20,\"vertical\":6458,\"favoriteLift\":5},"
            + "{\"resortID\":3,\"dayID\":2,\"runs\":4,\"vertical\":900,\"favoriteLift\":12},"
            + "{\"resortID\":1,\"dayID\":2,\"runs\":8,\"vertical\":2200,\"favoriteLift\":3}]}";
    private static final String MODEL_ANSWER = "{\"choices\":[{\"message\":{\"role\":\"assistant\","
            + "\"content\":\"What a day on the mountain!\"}}],"
            + "\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":30,\"estimated_cost_usd\":0.00081}}";
    private static final ResortInfoRetriever CORPUS = (question, resortId, timeout) ->
            List.of("Lift 5 - Summit Express (resort 3): High-speed quad with 383 vertical feet per ride.");

    private final List<String> statsCalls = new CopyOnWriteArrayList<>();
    private final List<JsonObject> modelCalls = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private URI baseUrl;
    private volatile int statsStatus = 200;
    private volatile int modelStatus = 200;

    @BeforeEach
    void startUpstreams() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        baseUrl = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        server.createContext("/skiers/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            statsCalls.add(path);
            if (statsStatus != 200) {
                send(exchange, statsStatus, "{}");
            } else {
                send(exchange, path.equals("/skiers/77/stats") ? 200 : 404, STATS);
            }
        });
        server.createContext("/v1/chat/completions", exchange -> {
            modelCalls.add(JsonParser.parseString(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject());
            send(exchange, modelStatus, modelStatus == 200 ? MODEL_ANSWER : "{}");
        });
        server.start();
    }

    @AfterEach
    void stopUpstreams() {
        server.stop(0);
    }

    private DailyRecapAgent agent(ResilienceSupport support) {
        return new DailyRecapAgent(baseUrl, baseUrl, CORPUS, support);
    }

    @Test
    void recapCombinesStatsFavoriteLiftAndModelNarrative() throws Exception {
        JobResult result = agent(new ResilienceSupport()).generateResult("77", "1");

        assertFalse(result.isFallback());
        assertTrue(result.getAnswer().startsWith("What a day on the mountain!"));
        assertTrue(result.getAnswer().contains("You skied 6,458 vertical feet across 20 runs on day 1; "
                + "your favorite lift was Lift 5 (Summit Express)."));
        assertTrue(result.getWarnings().isEmpty());
        assertEquals(new BigDecimal("0.00081"), result.getUsage().getEstimatedCostUsd());

        assertEquals(1, modelCalls.size());
        assertFalse(modelCalls.get(0).has("tools"), "a recap is one model call without tools");
        String prompt = modelCalls.get(0).getAsJsonArray("messages").get(1).getAsJsonObject()
                .get("content").getAsString();
        assertTrue(prompt.contains("Day 1: 20 runs, 6458 vertical feet at resort 3."));
        assertTrue(prompt.contains("Summit Express"));
    }

    @Test
    void sameSkierAndDayIsServedFromCacheWithoutCallingAnything() throws Exception {
        DailyRecapAgent agent = agent(new ResilienceSupport());
        JobResult first = agent.generateResult("77", "1");
        JobResult second = agent.generateResult("77", "1");

        assertEquals(first.getAnswer(), second.getAnswer());
        assertEquals(1, modelCalls.size(), "the repeated request is not charged again");
        assertEquals(1, statsCalls.size(), "a cached day needs no Stats API call");
        assertEquals(0, second.getUsage().getTotalTokens());
        assertEquals(1, agent.getCacheHits());
        assertEquals(1, agent.getCacheMisses());
    }

    @Test
    void latestDayIsTheHighestDayAndAddsUpEveryResort() throws Exception {
        DailyRecapAgent agent = agent(new ResilienceSupport());
        JobResult result = agent.generateResult("77", DailyRecapAgent.LATEST_DAY);

        // Day 2: 4 + 8 runs; the favorite lift comes from resort 1, the busier resort that day.
        assertTrue(result.getAnswer().contains("You skied 3,100 vertical feet across 12 runs on day 2; "
                + "your favorite lift was Lift 3."));

        agent.generateResult("77", "latest");
        assertEquals(2, statsCalls.size(), "'latest' must read the stats to know which day it is");
        assertEquals(1, modelCalls.size(), "but the recap itself comes from the cache");
    }

    @Test
    void modelErrorGivesStatsOnlyRecapAndIsNotCached() throws Exception {
        modelStatus = 503;
        DailyRecapAgent agent = agent(new ResilienceSupport());
        JobResult result = agent.generateResult("77", "1");

        assertTrue(result.isFallback());
        assertEquals(FallbackReason.LLM_HTTP_ERROR, result.getFallbackReason());
        assertTrue(result.getAnswer().contains("You skied 6,458 vertical feet across 20 runs on day 1"));

        modelStatus = 200;
        assertFalse(agent.generateResult("77", "1").isFallback(), "a fallback recap must not be cached");
    }

    @Test
    void openLlmBreakerSkipsTheModel() throws Exception {
        CircuitBreaker llm = new CircuitBreaker(1, 60_000);
        llm.recordFailure();
        ResilienceSupport support = new ResilienceSupport(llm, new Fallback(), new RetryPolicy(2, 200));

        JobResult result = agent(support).generateResult("77", "1");

        assertTrue(result.isFallback());
        assertEquals(FallbackReason.LLM_CIRCUIT_OPEN, result.getFallbackReason());
        assertEquals(0, modelCalls.size());
        assertEquals(0, result.getUsage().getTotalTokens());
    }

    @Test
    void statsOutageIsAWarningNotAModelFallback() throws Exception {
        statsStatus = 500;
        ResilienceSupport support = new ResilienceSupport();
        JobResult result = agent(support).generateResult("77", "1");

        assertFalse(result.isFallback());
        assertNull(result.getFallbackReason());
        assertEquals(List.of(Warning.STATS_UNAVAILABLE), result.getWarnings());
        assertEquals(0, modelCalls.size());
        assertEquals(CircuitBreaker.State.CLOSED, support.llmCircuitBreaker().getState(),
                "a Stats API outage must not trip the LLM breaker");
    }

    @Test
    void skierWithoutRecordsIsNotAStatsFailure() throws Exception {
        JobResult result = agent(new ResilienceSupport()).generateResult("88", "1");

        assertFalse(result.isFallback());
        assertTrue(result.getWarnings().isEmpty());
        assertTrue(result.getAnswer().contains("No skiing records were found for skier 88"));
        assertEquals(0, modelCalls.size());
    }

    @Test
    void dayWithoutRidesSaysSoWithoutCallingTheModel() throws Exception {
        JobResult result = agent(new ResilienceSupport()).generateResult("77", "9");

        assertTrue(result.getAnswer().contains("on day 9"));
        assertEquals(0, modelCalls.size());
    }

    @Test
    void invalidIdsFailTheJob() {
        DailyRecapAgent agent = agent(new ResilienceSupport());
        assertThrows(IllegalArgumentException.class, () -> agent.generateResult("abc", "1"));
        assertThrows(IllegalArgumentException.class, () -> agent.generateResult("77", "-2"));
    }

    @Test
    void recapWorksWithoutARetriever() throws Exception {
        JobResult result = new DailyRecapAgent(baseUrl, baseUrl, null, new ResilienceSupport())
                .generateResult("77", "1");

        assertTrue(result.getAnswer().contains("your favorite lift was Lift 5."));
    }

    @Test
    void liftLabelReadsTheNameFromTheCorpusTitle() {
        assertEquals("Lift 5 (Summit Express)",
                DailyRecapAgent.liftLabel(5, "Lift 5 - Summit Express (resort 3): text"));
        assertEquals("Lift 5 (Summit Express)", DailyRecapAgent.liftLabel(5, "Lift 5 - Summit Express: text"));
        assertEquals("Lift 5", DailyRecapAgent.liftLabel(5, "Lift 50 - Other (resort 3): text"));
        assertEquals("Lift 5", DailyRecapAgent.liftLabel(5, null));
    }

    private static void send(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
