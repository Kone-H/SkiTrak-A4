package async;
import agent.ConciergeAgent;
import agent.ResortInfoRetriever;
import com.google.gson.Gson;
import metrics.ConciergeMetrics;
import metrics.MetricsServlet;
import resilience.ResilienceSupport;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.servlet.ServletException;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import java.io.BufferedReader;
import java.util.concurrent.RejectedExecutionException;

/* HTTP: submit a job, query a job by id. */
/*workflow:
POST  →  {skierId: "abc", question: "..."} -> submitJob()-> return{ "jobId": "abc", "status": "PENDING" }     // create new job and return jobId immediately
GET   →  getJobId -> return { "status": "RUNNING", ... }                // still working -- query job status
GET   →  { "status": "SUCCEEDED", "result": "..." }  // done or error -- query job result
*/

//path with /jobs/ will be handled by this servlet
// Member 4: loadOnStartup = 1 builds the worker pool when the app deploys, so the recap
// and metrics servlets (loadOnStartup 2 and 3) can find the shared objects below.
@WebServlet(urlPatterns = "/jobs/*", loadOnStartup = 1)
public class JobStatusAPI extends HttpServlet{
    private Gson gson = new Gson();
    private JobStore store;
    private AsyncJobProcess jobProcessor;

    @Override
    public void init() throws ServletException{
        this.store = new JobStore();
        ResilienceSupport resilience = new ResilienceSupport();
        ResortInfoRetriever retriever = (ResortInfoRetriever) getServletContext()
                .getAttribute(ResortInfoRetriever.CONTEXT_ATTRIBUTE);
        AsyncJobProcess.Agent agent = new ConciergeAgent(retriever, resilience);
        // Member 4 (metrics): one recorder for concierge jobs, shared through the servlet context.
        ConciergeMetrics metrics = new ConciergeMetrics();
        this.jobProcessor = new AsyncJobProcess(this.store, agent, resilience, metrics);
        getServletContext().setAttribute(MetricsServlet.METRICS_ATTRIBUTE, metrics);
        getServletContext().setAttribute(MetricsServlet.PROCESSOR_ATTRIBUTE, jobProcessor);
        getServletContext().setAttribute(MetricsServlet.RESILIENCE_ATTRIBUTE, resilience);
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        //get path and validate
        String pathurl = req.getPathInfo();
        if(pathurl == null ||pathurl.length() <= 1){
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid request");
            return;
        }
        //get jobId from path
        String jobId = pathurl.substring(1);
        JobRecord job = store.getJob(jobId);
        if(job == null){
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "Job not found");
            return;
        }
        String json;
        //to get a full info(status & result); 
        //if not, likely get status but not result.
        synchronized(job){
            json = gson.toJson(job);
        }
        resp.getWriter().write(json);
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");
        JsonObject body;
        //parse JsonObject from request
        try{
            StringBuilder jsonBody = new StringBuilder();
            BufferedReader reader = req.getReader();
            String line;
            while((line = reader.readLine()) != null){
                jsonBody.append(line);
            }
            body = gson.fromJson(jsonBody.toString(), JsonObject.class);
        }catch(JsonParseException e){
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid request");
            return;
        }
        //validate body
        if(body == null || !body.has("skierId") || !body.has("question")
        || body.get("skierId").isJsonNull() || body.get("question").isJsonNull()){
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid request");
            return;
        }
        //get skierId and question from body
        String skierId = body.get("skierId").getAsString();
        String question = body.get("question").getAsString();
        if(skierId.isBlank() || question.isBlank()){
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "Invalid request");
            return;
        }
        //submit job to AsyncJobProcessor
        JobRecord job;
        try{
            job = jobProcessor.submitJob(skierId, question);
        }catch(RejectedExecutionException e){
            resp.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "unable to submit job"); //503 Service Unavailable
            return;
        }

        //generate Json response and return, like{"jobId": "abc", "status": "PENDING"}
        JsonObject response = new JsonObject();
        response.addProperty("jobId", job.getJobId());
        response.addProperty("status", job.getStatus().name());
        
        resp.setStatus(HttpServletResponse.SC_ACCEPTED);// 202 Accepted, no matter succeeded or failed for this job
        resp.getWriter().write(response.toString());
    }

    //create a ThreadPoolExecutor in init(), so should stop it when the servlet unloads.
    @Override
    public void destroy() {
        if(jobProcessor != null){
            jobProcessor.shutdown();
        }
    }
}


    

