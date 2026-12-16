package async;

import resilience.ResilienceSupport;

import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;


/* workflow: Create jobId -> save records in store -> enqueue work to thread */
public class AsyncJobProcess {
    /**
     * Worker contract. The original stub only implemented {@link #generateAnswer};
     * production {@code ConciergeAgent} implements {@link #generateResult} so the
     * job can keep fallback/usage metadata from the shared resilience helpers.
     */
    @FunctionalInterface
    public interface Agent {
        String generateAnswer(String skierId, String question) throws Exception;

        default JobResult generateResult(String skierId, String question) throws Exception {
            return new JobResult(generateAnswer(skierId, question), false, JobResult.Usage.NONE);
        }
    }

    private final JobStore store;
    private final Agent agent;
    private final ResilienceSupport resilience;
    private ThreadPoolExecutor workerpool;
    //queue to store unprocessed jobs
    private final BlockingQueue<Runnable> queue;

    public AsyncJobProcess(JobStore store, Agent agent) {
        this(store, agent, new ResilienceSupport());
    }

    public AsyncJobProcess(JobStore store, Agent agent, ResilienceSupport resilience) {
        this.store = store;
        this.agent = agent;
        this.resilience = resilience;
        this.queue = new LinkedBlockingQueue<>(100);
        this.workerpool = new ThreadPoolExecutor(4, 10, 0L, TimeUnit.MILLISECONDS, queue);
    }

    public JobRecord submitJob(String skierId, String question){
        if(skierId == null || question == null){
            throw new IllegalArgumentException("Skier ID and question cannot be null");
        }
        //generate jobId
        String jobId = UUID.randomUUID().toString();
        //create jobrecord
        JobRecord job = new JobRecord(jobId);
        //save jobrecord to store
        store.addJob(job);
        //enqueue work to thread
        try{
            JobRunnable task = new JobRunnable(job, skierId, question, agent, resilience);
            workerpool.execute(task);
        } catch (RejectedExecutionException e) {
            //when queue is full, submit current job rejected, remove it from store
            store.removeJob(jobId);
            throw e;
        }
        //return jobrecord, don't need to wait for the result
        return job;
    }

    public void shutdown(){
        workerpool.shutdown();
    }
   

}
