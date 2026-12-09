package async;

import java.util.concurrent.ConcurrentHashMap;
/* storage for job records: Save and look up JobRecord by jobId. -- not the job queue*/
public class JobStore {
    private final ConcurrentHashMap<String, JobRecord> jobRecords;


    public JobStore() {
        this.jobRecords = new ConcurrentHashMap<>();
    }

    public void addJob(JobRecord job) {
        jobRecords.put(job.getJobId(), job);
    }

    public JobRecord getJob(String jobId) {
        return jobRecords.get(jobId);
    }
    //if  job is failed to submit, remove it from store
    //queue is full
    public void removeJob(String jobId) {
        jobRecords.remove(jobId);
    }

}
