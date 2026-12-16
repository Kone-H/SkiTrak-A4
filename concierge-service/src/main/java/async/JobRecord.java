package async;

import java.util.List;

/* One job: jobId,status, and its result or error message. */
/*lifecycle: PENDING → RUNNING → SUCCEEDED/FAILED  && PENDING → FAILED */
public class JobRecord {
    private final String jobId;
    private JobStatus status;
    private String result;
    private String errorMessage;
    private Boolean fallback;
    private JobResult.FallbackReason fallbackReason;
    private List<JobResult.Warning> warnings;
    private JobResult.Usage usage;
    // Member 4 (metrics): wall-clock times in epoch ms. queue wait = started - created,
    // processing = finished - started, end-to-end = finished - created.
    private final long createdAtMs;
    private Long startedAtMs;
    private Long finishedAtMs;
    //constructor: initialize jobId. status must be PENDING, so no need to set here
    public JobRecord(String jobId) {
        if (jobId == null || jobId.isEmpty()) {
            throw new IllegalArgumentException("Job ID cannot be null or empty");
        }
        //result and error might be empty
        this.jobId = jobId;
        this.status = JobStatus.PENDING;
        this.createdAtMs = System.currentTimeMillis();
    }
    // getter
    public String getJobId() {
        return jobId;
    }
    public JobStatus getStatus() {
        return status;
    }
    public synchronized String getResult() {
        return result;
    }
    public synchronized String getErrorMessage() {
        return errorMessage;
    }
    // Member 4 (metrics) getters. fallback, fallbackReason, warnings and usage can be null.
    public synchronized Boolean getFallback() {
        return fallback;
    }
    public synchronized JobResult.FallbackReason getFallbackReason() {
        return fallbackReason;
    }
    public synchronized List<JobResult.Warning> getWarnings() {
        return warnings;
    }
    public synchronized JobResult.Usage getUsage() {
        return usage;
    }
    public long getCreatedAtMs() {
        return createdAtMs;
    }
    public synchronized Long getStartedAtMs() {
        return startedAtMs;
    }
    public synchronized Long getFinishedAtMs() {
        return finishedAtMs;
    }

    //setter: update status, should be synchronized
    public synchronized void setRunning() {
        if(this.status != JobStatus.PENDING) {
            throw new IllegalStateException("Job is not in pending state cannot be set to running");
        }
        this.status = JobStatus.RUNNING;
        this.startedAtMs = System.currentTimeMillis();
    }
    public synchronized void setSucceeded(String result) {
        setSucceededWithDetails(new JobResult(result, false, JobResult.Usage.NONE));
    }

    public synchronized void setSucceededWithDetails(JobResult result) {
        if(this.status != JobStatus.RUNNING) {
            throw new IllegalStateException("Job is not in running state cannot be set to succeeded");
        }
        this.status = JobStatus.SUCCEEDED;
        this.result = result.getAnswer();
        this.fallback = result.isFallback();
        this.fallbackReason = result.getFallbackReason();
        List<JobResult.Warning> resultWarnings = result.getWarnings();
        this.warnings = resultWarnings.isEmpty() ? null : resultWarnings;
        this.usage = result.getUsage();
        this.errorMessage = null;
        this.finishedAtMs = System.currentTimeMillis();
    }
    //running/pending -> failed
    public synchronized void setFailed(String errorMessage) {
        this.status = JobStatus.FAILED;
        this.errorMessage = errorMessage;
        this.result = null;
        this.fallback = null;
        this.fallbackReason = null;
        this.warnings = null;
        this.usage = null;
        this.finishedAtMs = System.currentTimeMillis();
    }
 }

