package resilience;

/**
 * Shared fault-tolerance helpers for the async job worker and the concierge agent.
 * One instance is created at servlet startup and passed into both so the circuit
 * breaker, retry policy, and fallback stay in sync across jobs.
 */
public final class ResilienceSupport {
    public static final int FAILURE_THRESHOLD = 3;
    public static final long COOLDOWN_MS = 10_000;
    public static final int MAX_RETRIES = 2;
    public static final long RETRY_DELAY_MS = 200;

    private final CircuitBreaker circuitBreaker;
    private final Fallback fallback;
    private final RetryPolicy retryPolicy;

    public ResilienceSupport() {
        this(new CircuitBreaker(FAILURE_THRESHOLD, COOLDOWN_MS),
                new Fallback(),
                new RetryPolicy(MAX_RETRIES, RETRY_DELAY_MS));
    }

    public ResilienceSupport(CircuitBreaker circuitBreaker, Fallback fallback, RetryPolicy retryPolicy) {
        this.circuitBreaker = circuitBreaker;
        this.fallback = fallback;
        this.retryPolicy = retryPolicy;
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public Fallback fallback() {
        return fallback;
    }

    public RetryPolicy retryPolicy() {
        return retryPolicy;
    }
}
