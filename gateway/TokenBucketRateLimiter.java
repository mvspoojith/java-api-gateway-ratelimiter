import java.util.concurrent.ConcurrentHashMap;

public class TokenBucketRateLimiter {
    private static class Bucket {
        double tokens;
        long lastRefillNanos;

        Bucket(double initialTokens, long nowNanos) {
            this.tokens = initialTokens;
            this.lastRefillNanos = nowNanos;
        }
    }

    private final double capacity;
    private final double refillPerSec;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(double capacity, double refillPerSec) {
        this.capacity = capacity;
        this.refillPerSec = refillPerSec;
    }

    public boolean allowRequest(String clientId) {
        long now = System.nanoTime();
        Bucket bucket = buckets.computeIfAbsent(clientId, k -> new Bucket(capacity, now));

        synchronized (bucket) {
            double elapsedSec = (now - bucket.lastRefillNanos) / 1_000_000_000.0;
            bucket.tokens = Math.min(capacity, bucket.tokens + elapsedSec * refillPerSec);
            bucket.lastRefillNanos = now;

            if (bucket.tokens >= 1.0) {
                bucket.tokens -= 1.0;
                return true;
            }
            return false;
        }
    }
}