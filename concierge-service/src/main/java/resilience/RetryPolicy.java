package resilience;
/*Retry policy: retry when:
1. retry count < maxRetries
2. HTTP 429 too many requests, server rate limit -- retry-after
3. 5xx errors, server error -- exponential backoff
*/
public class RetryPolicy {
    private int maxRetries;
    private long retryDelayMs;

    public RetryPolicy(int maxRetries, long retryDelayMs) {
        this.maxRetries = maxRetries;
        this.retryDelayMs = retryDelayMs;
    }

    public boolean shouldRetry(int retryCount, int statusCode) {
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
    // No max delay cap risk: a large Retry-After (or high 5xx backoff) can block a worker
    public long getRetryDelayMs(int statusCode, int hasRetryCount, String retryAfter) {
        //retry-after
        if(statusCode == 429 && retryAfter != null && !retryAfter.isBlank()) {
            try{
                long seconds = Long.parseLong(retryAfter.trim());
                long delay = Math.max(0, seconds) * 1000L ;
                return delay;
            } catch(NumberFormatException ignore) {
            }
        }
        //5xx errors, exponential backoff
        long delay = (long) (retryDelayMs * Math.pow(2, hasRetryCount));
        return delay;
    }

}
