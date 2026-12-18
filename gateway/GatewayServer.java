import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class GatewayServer {
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8080;

        List<UpstreamNode> upstreams = List.of(
                new UpstreamNode("http://127.0.0.1:9001"),
                new UpstreamNode("http://127.0.0.1:9002")
        );
        AtomicInteger rrIndex = new AtomicInteger(0);
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 5); // burst=10, refill=5/sec
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(500))
                .build();

        // Background active health checker (every 3 seconds)
        ScheduledExecutorService healthPool = Executors.newSingleThreadScheduledExecutor();
        healthPool.scheduleAtFixedRate(() -> {
            for (UpstreamNode node : upstreams) {
                if (!node.isAvailable()) continue;
                try {
                    HttpRequest req = HttpRequest.newBuilder(URI.create(node.baseUrl + "/health"))
                            .timeout(Duration.ofMillis(500)).GET().build();
                    HttpResponse<Void> resp = http.send(req, HttpResponse.BodyHandlers.discarding());
                    if (resp.statusCode() == 200) node.recordSuccess();
                    else node.recordFailure();
                } catch (Exception e) {
                    node.recordFailure();
                }
            }
        }, 3, 3, TimeUnit.SECONDS);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.setExecutor(Executors.newFixedThreadPool(16));

        server.createContext("/", exchange -> {
            String clientId = exchange.getRequestHeaders().getFirst("X-Client-Id");
            if (clientId == null) clientId = exchange.getRemoteAddress().getAddress().getHostAddress();

            if (!limiter.allowRequest(clientId)) {
                sendReply(exchange, 429, "429 Too Many Requests (Rate limit exceeded for " + clientId + ")\n");
                return;
            }

            UpstreamNode target = pickHealthyNode(upstreams, rrIndex);
            if (target == null) {
                sendReply(exchange, 503, "503 Service Unavailable (All upstreams OPEN)\n");
                return;
            }

            try {
                String path = exchange.getRequestURI().toString();
                HttpRequest upstreamReq = HttpRequest.newBuilder(URI.create(target.baseUrl + path))
                        .timeout(Duration.ofSeconds(2))
                        .GET().build();
                HttpResponse<String> resp = http.send(upstreamReq, HttpResponse.BodyHandlers.ofString());
                target.recordSuccess();
                sendReply(exchange, resp.statusCode(), resp.body());
            } catch (Exception e) {
                target.recordFailure();
                sendReply(exchange, 502, "502 Bad Gateway (" + target.baseUrl + " failed)\n");
            }
        });

        server.start();
        System.out.println("[Gateway] Listening on http://127.0.0.1:" + port + " -> upstreams [9001, 9002]");
    }

    private static UpstreamNode pickHealthyNode(List<UpstreamNode> nodes, AtomicInteger rrIndex) {
        int n = nodes.size();
        int start = Math.floorMod(rrIndex.getAndIncrement(), n);
        for (int i = 0; i < n; i++) {
            UpstreamNode candidate = nodes.get((start + i) % n);
            if (candidate.isAvailable()) return candidate;
        }
        return null;
    }

    private static void sendReply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}