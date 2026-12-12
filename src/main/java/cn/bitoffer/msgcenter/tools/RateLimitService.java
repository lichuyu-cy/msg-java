package cn.bitoffer.msgcenter.tools;

public interface RateLimitService {

    boolean isRequestAllowed(String sourceId, int channel, boolean isTimerMsg);

    RateLimitDecision checkTwoLevelQuota(String sourceId, int channel, boolean isTimerMsg);

    class RateLimitDecision {
        private final boolean allowed;
        private final String reason;

        private RateLimitDecision(boolean allowed, String reason) {
            this.allowed = allowed;
            this.reason = reason;
        }

        public static RateLimitDecision allow() {
            return new RateLimitDecision(true, "OK");
        }

        public static RateLimitDecision reject(String reason) {
            return new RateLimitDecision(false, reason);
        }

        public boolean isAllowed() {
            return allowed;
        }

        public String getReason() {
            return reason;
        }
    }
}
