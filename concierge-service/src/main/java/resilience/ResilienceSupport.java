package resilience;

/**
 * Shared fault-tolerance helpers for the async job worker and the concierge agent.
 * One instance is created at servlet startup and passed into both so retry and
 * fallback stay in sync across jobs. LLM and Stats API each have their own breaker.
 */
public final class ResilienceSupport {
    public static final int FAILURE_THRESHOLD = 3;
    public static final long COOLDOWN_MS = 10_000;
    public static final int MAX_RETRIES = 2;
    public static final long RETRY_DELAY_MS = 200;

    private final CircuitBreaker llmCircuitBreaker;
    private final CircuitBreaker statsCircuitBreaker;
    private final Fallback fallback;
    private final RetryPolicy retryPolicy;

    public ResilienceSupport() {
        this(new CircuitBreaker(FAILURE_THRESHOLD, COOLDOWN_MS),
                new Fallback(),
                new RetryPolicy(MAX_RETRIES, RETRY_DELAY_MS));
    }

    public ResilienceSupport(CircuitBreaker llmCircuitBreaker, Fallback fallback, RetryPolicy retryPolicy) {
        this(llmCircuitBreaker, new CircuitBreaker(FAILURE_THRESHOLD, COOLDOWN_MS), fallback, retryPolicy);
    }

    public ResilienceSupport(CircuitBreaker llmCircuitBreaker, CircuitBreaker statsCircuitBreaker,
            Fallback fallback, RetryPolicy retryPolicy) {
        this.llmCircuitBreaker = llmCircuitBreaker;
        this.statsCircuitBreaker = statsCircuitBreaker;
        this.fallback = fallback;
        this.retryPolicy = retryPolicy;
    }

    /** LLM / agent breaker. Same instance as {@link #llmCircuitBreaker()}. */
    public CircuitBreaker circuitBreaker() {
        return llmCircuitBreaker;
    }

    public CircuitBreaker llmCircuitBreaker() {
        return llmCircuitBreaker;
    }

    public CircuitBreaker statsCircuitBreaker() {
        return statsCircuitBreaker;
    }

    public Fallback fallback() {
        return fallback;
    }

    public RetryPolicy retryPolicy() {
        return retryPolicy;
    }
}
