import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class LoadTest {
    public static void main(String[] args) throws Exception {
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        URI target = URI.create("http://127.0.0.1:8080/api/hello");

        // --- Test 1: Burst Rate Limiting & Round-Robin ---
        System.out.println("=== Test 1: Single-User Burst (15 requests, burst=10) ===");
        for (int i = 1; i <= 15; i++) {
            HttpRequest req = HttpRequest.newBuilder(target)
                    .header("X-Client-Id", "user-1")
                    .GET().build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            System.out.printf("Req %2d -> HTTP %d | %s", i, resp.statusCode(), resp.body());
        }

        // --- Test 2: 1,000-Request Multi-Threaded Benchmark ---
        System.out.println("\n=== Test 2: 1,000 Requests across 16 Threads ===");
        int totalRequests = 1000;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Long> latenciesMs = Collections.synchronizedList(new ArrayList<>(totalRequests));
        AtomicInteger ok = new AtomicInteger(), limited = new AtomicInteger(), err = new AtomicInteger();

        long startAll = System.nanoTime();
        CountDownLatch latch = new CountDownLatch(totalRequests);

        for (int i = 0; i < totalRequests; i++) {
            String user = "user-" + (i % 100);
            pool.submit(() -> {
                long t0 = System.nanoTime();
                try {
                    HttpRequest req = HttpRequest.newBuilder(target)
                            .header("X-Client-Id", user)
                            .GET().build();
                    HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                    if (resp.statusCode() == 200) ok.incrementAndGet();
                    else if (resp.statusCode() == 429) limited.incrementAndGet();
                    else err.incrementAndGet();
                } catch (Exception e) {
                    err.incrementAndGet();
                } finally {
                    latenciesMs.add((System.nanoTime() - t0) / 1_000_000);
                    latch.countDown();
                }
            });
        }

        latch.await();
        long elapsedMs = (System.nanoTime() - startAll) / 1_000_000;
        pool.shutdown();

        Collections.sort(latenciesMs);
        double rps = (totalRequests * 1000.0) / Math.max(1, elapsedMs);
        long p50 = latenciesMs.get((int) (latenciesMs.size() * 0.50));
        long p95 = latenciesMs.get((int) (latenciesMs.size() * 0.95));
        long p99 = latenciesMs.get((int) (latenciesMs.size() * 0.99));

        System.out.printf("Completed %d reqs in %d ms (%.1f RPS)%n", totalRequests, elapsedMs, rps);
        System.out.printf("200 OK: %d | 429 Rate-Limited: %d | Errors: %d%n", ok.get(), limited.get(), err.get());
        System.out.printf("Latency -> p50: %d ms | p95: %d ms | p99: %d ms%n", p50, p95, p99);
    }
}