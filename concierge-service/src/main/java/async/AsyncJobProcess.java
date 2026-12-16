package async;

import resilience.ResilienceSupport;
import metrics.ConciergeMetrics;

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
    private final ConciergeMetrics metrics;
    private ThreadPoolExecutor workerpool;
    //queue to store unprocessed jobs
    private final BlockingQueue<Runnable> queue;

    public AsyncJobProcess(JobStore store, Agent agent) {
        this(store, agent, new ResilienceSupport());
    }

    public AsyncJobProcess(JobStore store, Agent agent, ResilienceSupport resilience) {
        this(store, agent, resilience, new ConciergeMetrics());
    }

    public AsyncJobProcess(JobStore store, Agent agent, ResilienceSupport resilience, ConciergeMetrics metrics) {
        this.store = store;
        this.agent = agent;
        this.resilience = resilience;
        this.metrics = metrics;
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
            // Member 4 (metrics): record every job when it ends, whatever the outcome.
            workerpool.execute(() -> {
                try {
                    task.run();
                } finally {
                    metrics.recordFinished(job);
                }
            });
            metrics.recordAccepted();
        } catch (RejectedExecutionException e) {
            //when queue is full, submit current job rejected, remove it from store
            store.removeJob(jobId);
            metrics.recordRejected();
            throw e;
        }
        //return jobrecord, don't need to wait for the result
        return job;
    }

    public void shutdown(){
        workerpool.shutdown();
    }

    // Member 4 (metrics) getters: live gauges of the worker pool and its queue.
    /** Jobs waiting in the queue for a free worker. */
    public int getQueueDepth() {
        return queue.size();
    }

    /** Maximum number of jobs the queue can hold. */
    public int getQueueCapacity() {
        return queue.size() + queue.remainingCapacity();
    }

    /** Workers currently running a job. */
    public int getActiveWorkers() {
        return workerpool.getActiveCount();
    }

    /** Worker threads that exist right now (between core and max size). */
    public int getPoolSize() {
        return workerpool.getPoolSize();
    }

    public int getMaxPoolSize() {
        return workerpool.getMaximumPoolSize();
    }

    public ConciergeMetrics getMetrics() {
        return metrics;
    }
   

}
