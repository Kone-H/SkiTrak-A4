package async;

import resilience.ResilienceSupport;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

public class JobRunnable implements Runnable {
    private final JobRecord job;
    private final String skierId;
    private final String question;
    private final AsyncJobProcess.Agent agent; // member 2's agent logic to generate answer
    private final ResilienceSupport resilience;

    public JobRunnable(JobRecord job, String skierId, String question, AsyncJobProcess.Agent agent) {
        this(job, skierId, question, agent, new ResilienceSupport());
    }

    public JobRunnable(JobRecord job, String skierId, String question, AsyncJobProcess.Agent agent,
            ResilienceSupport resilience) {
        this.job = job;
        this.skierId = skierId;
        this.question = question;
        this.agent = agent;
        this.resilience = resilience;
    }

    //update job status and generate answer
    @Override
    public void run(){
        job.setRunning();
        try{
            job.setSucceededWithDetails(agent.generateResult(skierId, question));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            job.setFailed("Agent job was interrupted");
        } catch (IllegalArgumentException e) {
            job.setFailed(e.getMessage());
        } catch (IOException | TimeoutException e) {
            // Stats API (or other SkiTrak IO) failed after retries. Do not count this
            // against the LLM breaker — that only records model.ask failures.
            resilience.statsCircuitBreaker().recordFailure();
            job.setSucceededWithDetails(new JobResult(
                    resilience.fallback().FallbackAnswer("Skiing stats are temporarily unavailable."),
                    true, JobResult.Usage.NONE));
        } catch (Exception e) {
            job.setFailed(e.getMessage());
        }
    }

}
