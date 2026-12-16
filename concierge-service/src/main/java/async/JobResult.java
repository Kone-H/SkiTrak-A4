package async;

import java.math.BigDecimal;
import java.util.List;

public final class JobResult {
    private final String answer;
    private final boolean fallback;
    private final Usage usage;
    private final FallbackReason fallbackReason;
    private final List<Warning> warnings;

    public JobResult(String answer, boolean fallback, Usage usage) {
        this(answer, fallback, usage, null);
    }

    public JobResult(String answer, boolean fallback, Usage usage, FallbackReason fallbackReason) {
        this(answer, fallback, usage, fallbackReason, List.of());
    }

    public JobResult(String answer, boolean fallback, Usage usage, FallbackReason fallbackReason,
            List<Warning> warnings) {
        this.answer = answer;
        this.fallback = fallback;
        this.usage = usage;
        this.fallbackReason = fallback ? fallbackReason : null;
        this.warnings = List.copyOf(warnings);
    }

    public String getAnswer() {
        return answer;
    }

    public boolean isFallback() {
        return fallback;
    }

    public Usage getUsage() {
        return usage;
    }

    public FallbackReason getFallbackReason() {
        return fallbackReason;
    }

    public List<Warning> getWarnings() {
        return warnings;
    }

    public enum Warning {
        STATS_UNAVAILABLE
    }

    public enum FallbackReason {
        LLM_CIRCUIT_OPEN,
        LLM_TIMEOUT,
        LLM_HTTP_ERROR
    }

    public static final class Usage {
        public static final Usage NONE = new Usage(0, 0, BigDecimal.ZERO, 0);

        private final long promptTokens;
        private final long completionTokens;
        private final long totalTokens;
        private final BigDecimal estimatedCostUsd;
        private final int responsesWithUsage;

        private Usage(long promptTokens, long completionTokens, BigDecimal estimatedCostUsd, int responsesWithUsage) {
            this.promptTokens = promptTokens;
            this.completionTokens = completionTokens;
            this.totalTokens = promptTokens + completionTokens;
            this.estimatedCostUsd = estimatedCostUsd;
            this.responsesWithUsage = responsesWithUsage;
        }

        public Usage addResponse(long promptTokens, long completionTokens, BigDecimal estimatedCostUsd) {
            return new Usage(this.promptTokens + promptTokens, this.completionTokens + completionTokens,
                    this.estimatedCostUsd.add(estimatedCostUsd), responsesWithUsage + 1);
        }

        public long getTotalTokens() {
            return totalTokens;
        }

        public long getPromptTokens() {
            return promptTokens;
        }

        public long getCompletionTokens() {
            return completionTokens;
        }

        public BigDecimal getEstimatedCostUsd() {
            return estimatedCostUsd;
        }

        public int getResponsesWithUsage() {
            return responsesWithUsage;
        }
    }
}
