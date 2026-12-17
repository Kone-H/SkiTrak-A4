package resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
/*Retry policy: retry when:
1. retry count < maxRetries
2. HTTP 429 too many requests, server rate limit -- retry-after
3. 5xx errors, server error -- exponential backoff
*/
public class RetryPolicy {
    private int maxRetries;
    private long retryDelayMs;
    // Member 4 (metrics): downstream responses seen, counted before the retry decision.
    private final AtomicLong rateLimitedResponses = new AtomicLong();
    private final AtomicLong serverErrorResponses = new AtomicLong();

    public RetryPolicy(int maxRetries, long retryDelayMs) {
        this.maxRetries = maxRetries;
        this.retryDelayMs = retryDelayMs;
    }

    public boolean shouldRetry(int retryCount, int statusCode) {
        if (statusCode == 429) {
            rateLimitedResponses.incrementAndGet();
        } else if (statusCode >= 500 && statusCode < 600) {
            serverErrorResponses.incrementAndGet();
        }
        if(retryCount >= maxRetries) {
            return false;
        }
        //HTTP 429 too many requests, server rate limit， retry-after
        if(statusCode == 429){
            return true;
        }
        //5xx errors, server error
        if(statusCode >= 500 && statusCode < 600) {
            return true;

        }
        return false;
    }
    // 3 params: statusCode, hasRetryCount, retryAfter (server says how long to wait).
    public long getRetryDelayMs(int statusCode, int hasRetryCount, String retryAfter) {
        //retry-after
        if(statusCode == 429 && retryAfter != null && !retryAfter.isBlank()) {
            try{
                long seconds = Long.parseLong(retryAfter.trim());
                return TimeUnit.SECONDS.toMillis(Math.max(0, seconds));
            } catch(NumberFormatException ignore) {
                try {
                    Instant retryAt = ZonedDateTime.parse(retryAfter.trim(), DateTimeFormatter.RFC_1123_DATE_TIME)
                            .toInstant();
                    return Math.max(0, Duration.between(Instant.now(), retryAt).toMillis());
                } catch (DateTimeParseException ignored) {
                    // Use the normal backoff for a malformed header.
                }
            }
        }
        //5xx errors, exponential backoff
        long delay = (long) (retryDelayMs * Math.pow(2, hasRetryCount));
        return delay;
    }

    // Member 4 (metrics) getters
    /** HTTP 429 responses from any downstream call (Mock LLM or SkiTrak APIs). */
    public long getRateLimitedResponses() {
        return rateLimitedResponses.get();
    }

    /** HTTP 5xx responses from any downstream call. */
    public long getServerErrorResponses() {
        return serverErrorResponses.get();
    }

    public void resetCounters() {
        rateLimitedResponses.set(0);
        serverErrorResponses.set(0);
    }

}
