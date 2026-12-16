package agent;

import resilience.RetryPolicy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class DownstreamHttp {
    private static final long MAX_RETRY_DELAY_MS = 1500;

    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();
    private final RetryPolicy retryPolicy;

    DownstreamHttp() {
        this(new RetryPolicy(2, 200));
    }

    DownstreamHttp(RetryPolicy retryPolicy) {
        this.retryPolicy = retryPolicy;
    }

    HttpResponse<String> send(HttpRequest request, Duration timeout, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        for (int retries = 0; ; retries++) {
            long waitNanos = Math.min(timeout.toNanos(), remaining(deadline).toNanos());
            CompletableFuture<HttpResponse<String>> pending =
                    client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
            HttpResponse<String> response;
            try {
                response = pending.get(waitNanos, TimeUnit.NANOSECONDS);
            } catch (InterruptedException | TimeoutException e) {
                pending.cancel(true);
                throw e;
            } catch (ExecutionException e) {
                throw new IOException("Request to " + request.uri().getPath() + " failed", e.getCause());
            }

            int status = response.statusCode();
            if (!retryPolicy.shouldRetry(retries, status)) {
                return response;
            }
            String retryAfter = response.headers().firstValue("Retry-After").orElse(null);
            long delay = retryPolicy.getRetryDelayMs(status, retries, retryAfter);
            if (delay < 0 || delay > MAX_RETRY_DELAY_MS
                    || TimeUnit.MILLISECONDS.toNanos(delay) >= deadline - System.nanoTime()) {
                return response;
            }
            Thread.sleep(delay);
        }
    }

    static Duration remaining(long deadline) throws TimeoutException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) {
            throw new TimeoutException("Agent job time budget expired");
        }
        return Duration.ofNanos(nanos);
    }

    static void requireSuccess(HttpResponse<?> response, String service) throws IOException {
        if (response.statusCode() != 200) {
            throw new HttpStatusException(service, response.statusCode());
        }
    }

    static final class HttpStatusException extends IOException {
        HttpStatusException(String service, int statusCode) {
            super(service + " returned HTTP " + statusCode);
        }
    }

    static URI endpoint(URI baseUrl, String path) {
        return URI.create(baseUrl.toString().replaceFirst("/+$", "") + path);
    }
}
