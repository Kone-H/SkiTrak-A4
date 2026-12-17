package recap;

import agent.DailyRecapAgent;
import agent.ResortInfoRetriever;
import async.AsyncJobProcess;
import async.JobRecord;
import async.JobStore;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import metrics.ConciergeMetrics;
import metrics.MetricsServlet;
import resilience.ResilienceSupport;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;
import javax.servlet.ServletContext;
import javax.servlet.ServletException;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

/**
 * Member 4 (Task B): end-of-day recap jobs.
 *
 * POST /concierge/recaps        {"skierId":"77","dayId":1}   (dayId optional: latest day)
 *                               -> 202 {"jobId":"...","status":"PENDING"}, 503 when the queue is full
 * GET  /concierge/recaps/{id}   -> the job, in the same JSON shape as /concierge/jobs/{id}
 *
 * Recaps run on their own AsyncJobProcess (a bulkhead): an end-of-day burst of recap jobs
 * fills this queue, not the concierge queue, so live questions keep their workers.
 * Both pools share one ResilienceSupport, so the LLM circuit breaker sees every model call.
 */
@WebServlet(urlPatterns = {"/recaps", "/recaps/*"}, loadOnStartup = 2)
public class RecapServlet extends HttpServlet {
    private final Gson gson = new Gson();
    private JobStore store;
    private AsyncJobProcess processor;

    @Override
    public void init() throws ServletException {
        ServletContext context = getServletContext();
        // Created by JobStatusAPI (loadOnStartup = 1); fall back to a private one if it is missing.
        ResilienceSupport resilience = (ResilienceSupport) context.getAttribute(MetricsServlet.RESILIENCE_ATTRIBUTE);
        if (resilience == null) {
            resilience = new ResilienceSupport();
        }
        ResortInfoRetriever retriever = (ResortInfoRetriever) context.getAttribute(ResortInfoRetriever.CONTEXT_ATTRIBUTE);
        DailyRecapAgent agent = new DailyRecapAgent(retriever, resilience);
        ConciergeMetrics metrics = new ConciergeMetrics();
        store = new JobStore();
        processor = new AsyncJobProcess(store, agent, resilience, metrics);
        context.setAttribute(MetricsServlet.RECAP_METRICS_ATTRIBUTE, metrics);
        context.setAttribute(MetricsServlet.RECAP_PROCESSOR_ATTRIBUTE, processor);
        context.setAttribute(MetricsServlet.RECAP_CACHE_ATTRIBUTE, agent);
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        if (path != null && !path.equals("/")) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "POST /recaps");
            return;
        }
        JsonObject body;
        try {
            StringBuilder json = new StringBuilder();
            BufferedReader reader = req.getReader();
            String line;
            while ((line = reader.readLine()) != null) {
                json.append(line);
            }
            body = gson.fromJson(json.toString(), JsonObject.class);
        } catch (JsonParseException e) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid JSON");
            return;
        }
        String skierId = text(body, "skierId");
        String dayId = text(body, "dayId");
        if (skierId == null || skierId.isBlank()) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "skierId is required");
            return;
        }
        if (dayId == null || dayId.isBlank()) {
            dayId = DailyRecapAgent.LATEST_DAY;
        }

        JobRecord job;
        try {
            job = processor.submitJob(skierId, dayId);
        } catch (RejectedExecutionException e) {
            resp.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Recap queue is full, retry later");
            return;
        }
        JsonObject response = new JsonObject();
        response.addProperty("jobId", job.getJobId());
        response.addProperty("status", job.getStatus().name());
        resp.setStatus(HttpServletResponse.SC_ACCEPTED);
        writeJson(resp, response.toString());
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String path = req.getPathInfo();
        if (path == null || path.length() <= 1) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Use GET /recaps/{jobId}");
            return;
        }
        JobRecord job = store.getJob(path.substring(1));
        if (job == null) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Job not found");
            return;
        }
        String json;
        synchronized (job) {
            json = gson.toJson(job);
        }
        writeJson(resp, json);
    }

    @Override
    public void destroy() {
        if (processor != null) {
            processor.shutdown();
        }
    }

    /** Reads a string or number field; null when missing or JSON null. */
    private static String text(JsonObject body, String name) {
        if (body == null || !body.has(name)) {
            return null;
        }
        JsonElement value = body.get(name);
        return value == null || !value.isJsonPrimitive() ? null : value.getAsString();
    }

    private static void writeJson(HttpServletResponse resp, String json) throws IOException {
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        resp.getWriter().write(json);
    }
}
