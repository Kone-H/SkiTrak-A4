package async;

public enum JobStatus {
    PENDING,
    RUNNING,
    SUCCEEDED,
    FAILED;
    //return whether the job has finished status
    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED;
    }
}
