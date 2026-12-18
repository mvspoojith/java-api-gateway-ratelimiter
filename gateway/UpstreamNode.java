public class UpstreamNode {
    public enum State { CLOSED, OPEN, HALF_OPEN }

    public final String baseUrl;
    private State state = State.CLOSED;
    private int consecutiveFailures = 0;
    private long openUntilMillis = 0;

    private static final int FAILURE_THRESHOLD = 3;
    private static final long COOLDOWN_MS = 5000;

    public UpstreamNode(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public synchronized boolean isAvailable() {
        if (state == State.CLOSED) return true;
        if (state == State.OPEN && System.currentTimeMillis() >= openUntilMillis) {
            state = State.HALF_OPEN;
            System.out.println("[CircuitBreaker] " + baseUrl + " -> HALF_OPEN (testing recovery)");
            return true;
        }
        return state == State.HALF_OPEN;
    }

    public synchronized void recordSuccess() {
        if (state != State.CLOSED) {
            System.out.println("[CircuitBreaker] " + baseUrl + " -> CLOSED (recovered!)");
        }
        state = State.CLOSED;
        consecutiveFailures = 0;
    }

    public synchronized void recordFailure() {
        consecutiveFailures++;
        if (state == State.HALF_OPEN || consecutiveFailures >= FAILURE_THRESHOLD) {
            state = State.OPEN;
            openUntilMillis = System.currentTimeMillis() + COOLDOWN_MS;
            System.out.println("[CircuitBreaker] " + baseUrl + " -> OPEN for " + COOLDOWN_MS + "ms");
        }
    }
}