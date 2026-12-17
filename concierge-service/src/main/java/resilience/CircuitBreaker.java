package resilience;

public class CircuitBreaker {
    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }
    private final int failureThreshold;
    private final long cooldownMs;
    private State state = State.CLOSED;
    private int consecutiveFailures = 0;
    private long openSince;
    // Member 4 (metrics): how often the breaker opened, and how many calls it blocked.
    private long timesOpened = 0;
    private long shortCircuited = 0;


    public CircuitBreaker(int failureThreshold, long cooldownMs) {
        this.failureThreshold = failureThreshold;
        this.cooldownMs = cooldownMs;
    }

    public synchronized boolean allowRequest() {
        if(state == State.CLOSED) {
            return true;
        }
        if(state == State.HALF_OPEN) {
            return true;
        }
        //OPEN
        long now = System.currentTimeMillis();
        long elapsed = now - openSince;
        if(elapsed > cooldownMs) {
            this.state = State.HALF_OPEN;
            return true;
        }
        shortCircuited++;
        return false;
    }

    public synchronized void recordSuccess() {
        //reset
        consecutiveFailures = 0; 
        this.state = State.CLOSED;
    }

    public synchronized void recordFailure() {
        consecutiveFailures++;
        if(consecutiveFailures >= failureThreshold ||state == State.HALF_OPEN) {
        this.state = State.OPEN;
        this.openSince = System.currentTimeMillis();
            timesOpened++;
        }
    }

    // Member 4 (metrics) getters
    public synchronized State getState() {
        return state;
    }

    public synchronized long getTimesOpened() {
        return timesOpened;
    }

    public synchronized long getShortCircuited() {
        return shortCircuited;
    }

    /** Clears the counters between load-test runs; the breaker state is not touched. */
    public synchronized void resetCounters() {
        timesOpened = 0;
        shortCircuited = 0;
    }
}
