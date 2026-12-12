package async;

public class JobRunnable implements Runnable {
    private final JobRecord job;
    private final String skierId;
    private final String question;
    private final AsyncJobProcess.Agent agent; // member 2's agent logic to generate answer

    public JobRunnable(JobRecord job, String skierId, String question, AsyncJobProcess.Agent agent) {
        this.job = job;
        this.skierId = skierId;
        this.question = question;
        this.agent = agent;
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
        } catch (Exception e) {
            job.setFailed(e.getMessage());
        } 
    }
    
}
