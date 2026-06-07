package kvstore;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class KvNode {
    private final String nodeId;
    private final String bind;
    private final int port;
    private final Map<String, String> peers;
    private final List<String> nodeIds;
    private final Map<String, PeerState> peerState = new LinkedHashMap<>();
    private final LocalStore store;
    private final int replicationFactor;
    private final int requiredAcks;
    private final double requestTimeoutSeconds;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(2)).build();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private volatile String leader;
    private HttpServer server;

    public KvNode(
            String nodeId,
            String bind,
            int port,
            Map<String, String> peers,
            Path dataDir,
            int replicationFactor,
            int requiredAcks,
            double requestTimeoutSeconds
    ) throws IOException {
        this.nodeId = nodeId;
        this.bind = bind;
        this.port = port;
        this.peers = new LinkedHashMap<>(peers);
        this.peers.putIfAbsent(nodeId, "http://127.0.0.1:" + port);
        this.nodeIds = new ArrayList<>(this.peers.keySet());
        Collections.sort(this.nodeIds);
        this.replicationFactor = replicationFactor <= 0 ? this.nodeIds.size() : Math.min(replicationFactor, this.nodeIds.size());
        this.requiredAcks = Math.max(1, requiredAcks);
        this.requestTimeoutSeconds = requestTimeoutSeconds;
        this.store = new LocalStore(dataDir, nodeId);
        for (Map.Entry<String, String> entry : this.peers.entrySet()) {
            if (!entry.getKey().equals(nodeId)) {
                this.peerState.put(entry.getKey(), new PeerState(entry.getValue()));
            }
        }
        this.leader = highestAliveId();
    }

    public void start() throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(bind, port), 0);
        this.server.createContext("/", this::handle);
        this.server.setExecutor(Executors.newCachedThreadPool());
        this.server.start();
        this.scheduler.scheduleAtFixedRate(this::heartbeatOnce, 1, 1, TimeUnit.SECONDS);
        this.scheduler.scheduleAtFixedRate(this::recoverOnce, 2, 2, TimeUnit.SECONDS);
        System.out.printf("%s (%s, java) listening on %s:%d%n", nodeId, role(), bind, port);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            URI uri = exchange.getRequestURI();
            String path = uri.getPath();
            String method = exchange.getRequestMethod();
            Map<String, List<String>> query = parseQuery(uri.getRawQuery());

            if (path.equals("/status") && method.equals("GET")) {
                sendJson(exchange, 200, status());
            } else if (path.equals("/keys") && method.equals("GET")) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("keys", store.visibleKeys());
                sendJson(exchange, 200, body);
            } else if (path.startsWith("/partition/") && method.equals("GET")) {
                sendJson(exchange, 200, partitionInfo(decodePath(path.substring("/partition/".length()))));
            } else if (path.startsWith("/kv/")) {
                handleKv(exchange, method, decodePath(path.substring("/kv/".length())), query);
            } else if (path.equals("/internal/heartbeat") && method.equals("GET")) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("leader", leader);
                body.put("role", role());
                body.put("implementation", "java");
                sendJson(exchange, 200, body);
            } else if (path.equals("/internal/replicate") && method.equals("POST")) {
                Map<String, Object> request = readJson(exchange);
                Record record = Record.fromMap(asMap(request.get("record")));
                boolean applied = store.applyRecord(record, true);
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("applied", applied);
                sendJson(exchange, 200, body);
            } else if (path.equals("/internal/election") && method.equals("POST")) {
                leader = highestAliveId();
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("leader", leader);
                sendJson(exchange, 200, body);
            } else if (path.equals("/internal/leader") && method.equals("POST")) {
                Map<String, Object> request = readJson(exchange);
                Object nextLeader = request.get("leader");
                if (nextLeader instanceof String && peers.containsKey((String) nextLeader)) {
                    leader = (String) nextLeader;
                }
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("leader", leader);
                sendJson(exchange, 200, body);
            } else if (path.equals("/internal/ops") && method.equals("GET")) {
                long since = Long.parseLong(query.getOrDefault("since", List.of("0")).get(0));
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("ops", recordsToMaps(store.opsSince(since)));
                sendJson(exchange, 200, body);
            } else if (path.equals("/internal/sync") && method.equals("POST")) {
                Map<String, Object> request = readJson(exchange);
                int applied = 0;
                for (Object item : asList(request.get("ops"))) {
                    if (store.applyRecord(Record.fromMap(asMap(item)), true)) {
                        applied++;
                    }
                }
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("applied", applied);
                sendJson(exchange, 200, body);
            } else {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", false);
                body.put("error", "unknown endpoint");
                sendJson(exchange, 404, body);
            }
        } catch (Exception exc) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("ok", false);
            body.put("nodeId", nodeId);
            body.put("error", exc.toString());
            sendJson(exchange, 500, body);
        }
    }

    private void handleKv(HttpExchange exchange, String method, String key, Map<String, List<String>> query) throws IOException {
        if (method.equals("GET")) {
            String coordinator = coordinatorForKey(key);
            if (!coordinator.equals(nodeId) && !query.containsKey("forwarded")) {
                Response forwarded = forward("GET", coordinator, "/kv/" + encodePath(key) + "?forwarded=1", null);
                if (forwarded != null) {
                    sendJson(exchange, forwarded.status, forwarded.body);
                    return;
                }
            }
            Record record = store.get(key);
            if (record == null || record.deleted) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", false);
                body.put("nodeId", nodeId);
                body.put("key", key);
                body.put("error", "not found");
                sendJson(exchange, 404, body);
            } else {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", true);
                body.put("nodeId", nodeId);
                body.put("record", record.toMap());
                sendJson(exchange, 200, body);
            }
            return;
        }

        if (!method.equals("PUT") && !method.equals("DELETE")) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("ok", false);
            body.put("error", "method not allowed");
            sendJson(exchange, 405, body);
            return;
        }

        String coordinator = coordinatorForKey(key);
        if (!coordinator.equals(nodeId) && !query.containsKey("forwarded")) {
            Map<String, Object> requestBody = method.equals("PUT") ? readJson(exchange) : null;
            Response forwarded = forward(method, coordinator, "/kv/" + encodePath(key) + "?forwarded=1", requestBody);
            if (forwarded != null) {
                sendJson(exchange, forwarded.status, forwarded.body);
                return;
            }
            if (!replicaSet(key).contains(nodeId)) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("ok", false);
                body.put("error", "coordinator unavailable");
                sendJson(exchange, 503, body);
                return;
            }
            if (method.equals("PUT")) {
                coordinatePut(exchange, key, requestBody);
            } else {
                coordinateDelete(exchange, key);
            }
            return;
        }

        if (method.equals("PUT")) {
            coordinatePut(exchange, key, readJson(exchange));
        } else {
            coordinateDelete(exchange, key);
        }
    }

    private void coordinatePut(HttpExchange exchange, String key, Map<String, Object> body) throws IOException {
        if (body == null || !body.containsKey("value")) {
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("ok", false);
            response.put("error", "PUT body must contain value");
            sendJson(exchange, 400, response);
            return;
        }
        Record record = store.localPut(key, String.valueOf(body.get("value")));
        sendJson(exchange, 200, replicateResponse(record));
    }

    private void coordinateDelete(HttpExchange exchange, String key) throws IOException {
        Record record = store.localDelete(key);
        sendJson(exchange, 200, replicateResponse(record));
    }

    private Map<String, Object> replicateResponse(Record record) {
        List<String> targets = replicaSet(record.key);
        List<String> acks = new ArrayList<>();
        Map<String, Object> failures = new LinkedHashMap<>();
        for (String target : targets) {
            if (target.equals(nodeId)) {
                continue;
            }
            Response response = sendReplicate(target, record);
            if (response != null && response.status < 300 && Boolean.TRUE.equals(response.body.get("ok"))) {
                acks.add(target);
            } else {
                failures.put(target, response == null ? Map.of("error", "unreachable") : response.body);
            }
        }
        int required = Math.min(requiredAcks, targets.size());
        boolean ok = 1 + acks.size() >= required;
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", ok);
        body.put("nodeId", nodeId);
        body.put("primary", primaryForKey(record.key));
        body.put("coordinator", nodeId);
        body.put("replicas", targets);
        body.put("replicaAcks", acks);
        body.put("replicaFailures", failures);
        body.put("requiredAcks", required);
        body.put("record", record.toMap());
        body.put("leader", leader);
        return body;
    }

    private Response sendReplicate(String target, Record record) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("record", record.toMap());
        Response response = request("POST", peers.get(target) + "/internal/replicate", body);
        if (response != null && response.status < 300) {
            markAlive(target);
        } else {
            markDead(target);
        }
        return response;
    }

    private Response forward(String method, String target, String path, Map<String, Object> body) {
        if (!peers.containsKey(target)) {
            return null;
        }
        Response response = request(method, peers.get(target) + path, body);
        if (response != null && response.status < 500) {
            markAlive(target);
        } else {
            markDead(target);
        }
        return response;
    }

    private void heartbeatOnce() {
        for (Map.Entry<String, String> entry : peers.entrySet()) {
            String peer = entry.getKey();
            if (peer.equals(nodeId)) {
                continue;
            }
            Response response = request("GET", entry.getValue() + "/internal/heartbeat", null);
            if (response != null && response.status < 300 && Boolean.TRUE.equals(response.body.get("ok"))) {
                markAlive(peer);
            } else {
                markDead(peer);
            }
        }
        String nextLeader = highestAliveId();
        if (!nextLeader.equals(leader)) {
            leader = nextLeader;
            announceLeader();
        }
    }

    private void recoverOnce() {
        for (Map.Entry<String, String> entry : peers.entrySet()) {
            String peer = entry.getKey();
            if (peer.equals(nodeId) || !peerAlive(peer)) {
                continue;
            }
            Response response = request("GET", entry.getValue() + "/internal/ops?since=0", null);
            if (response != null && response.status < 300 && Boolean.TRUE.equals(response.body.get("ok"))) {
                for (Object item : asList(response.body.get("ops"))) {
                    store.applyRecord(Record.fromMap(asMap(item)), true);
                }
            }
        }
    }

    private void announceLeader() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("leader", leader);
        for (Map.Entry<String, String> entry : peers.entrySet()) {
            if (!entry.getKey().equals(nodeId) && peerAlive(entry.getKey())) {
                request("POST", entry.getValue() + "/internal/leader", body);
            }
        }
    }

    private Response request(String method, String url, Map<String, Object> body) {
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(java.time.Duration.ofMillis((long) (requestTimeoutSeconds * 1000)))
                    .header("Content-Type", "application/json");
            if (body == null) {
                builder.method(method, HttpRequest.BodyPublishers.noBody());
            } else {
                builder.method(method, HttpRequest.BodyPublishers.ofString(Json.stringify(body)));
            }
            HttpResponse<String> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            Map<String, Object> parsed = response.body().isBlank()
                    ? new LinkedHashMap<>()
                    : asMap(Json.parse(response.body()));
            return new Response(response.statusCode(), parsed);
        } catch (Exception ignored) {
            return null;
        }
    }

    private String primaryForKey(String key) {
        return nodeIds.get(sha256Modulo(key, nodeIds.size()));
    }

    private List<String> replicaSet(String key) {
        String primary = primaryForKey(key);
        int start = nodeIds.indexOf(primary);
        List<String> result = new ArrayList<>();
        for (int offset = 0; offset < replicationFactor; offset++) {
            result.add(nodeIds.get((start + offset) % nodeIds.size()));
        }
        return result;
    }

    private String coordinatorForKey(String key) {
        for (String candidate : replicaSet(key)) {
            if (candidate.equals(nodeId) || peerAlive(candidate)) {
                return candidate;
            }
        }
        return nodeId;
    }

    private Map<String, Object> partitionInfo(String key) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("key", key);
        body.put("nodeId", nodeId);
        body.put("primary", primaryForKey(key));
        body.put("replicas", replicaSet(key));
        body.put("coordinator", coordinatorForKey(key));
        body.put("nodeIds", nodeIds);
        body.put("rule", "sha256(key) % node_count");
        return body;
    }

    private Map<String, Object> status() {
        Map<String, Object> peerBody = new LinkedHashMap<>();
        List<String> aliveNodes = new ArrayList<>();
        aliveNodes.add(nodeId);
        synchronized (peerState) {
            for (Map.Entry<String, PeerState> entry : peerState.entrySet()) {
                Map<String, Object> state = new LinkedHashMap<>();
                state.put("url", entry.getValue().url);
                state.put("alive", entry.getValue().alive);
                state.put("lastSeenSecondsAgo", entry.getValue().lastSeenMillis == 0
                        ? null
                        : (Instant.now().toEpochMilli() - entry.getValue().lastSeenMillis) / 1000.0);
                peerBody.put(entry.getKey(), state);
                if (entry.getValue().alive) {
                    aliveNodes.add(entry.getKey());
                }
            }
        }
        Collections.sort(aliveNodes);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("nodeId", nodeId);
        body.put("implementation", "java");
        body.put("role", role());
        body.put("leader", leader);
        body.put("aliveNodes", aliveNodes);
        body.put("peers", peerBody);
        body.put("nodeIds", nodeIds);
        body.put("replicationFactor", replicationFactor);
        body.put("requiredAcks", requiredAcks);
        body.put("store", store.stats());
        return body;
    }

    private String role() {
        return nodeId.equals(leader) ? "leader" : "follower";
    }

    private boolean peerAlive(String peer) {
        if (peer.equals(nodeId)) {
            return true;
        }
        synchronized (peerState) {
            PeerState state = peerState.get(peer);
            return state != null && state.alive;
        }
    }

    private String highestAliveId() {
        Set<String> alive = new LinkedHashSet<>();
        alive.add(nodeId);
        synchronized (peerState) {
            for (Map.Entry<String, PeerState> entry : peerState.entrySet()) {
                if (entry.getValue().alive) {
                    alive.add(entry.getKey());
                }
            }
        }
        return alive.stream().max(Comparator.naturalOrder()).orElse(nodeId);
    }

    private void markAlive(String peer) {
        synchronized (peerState) {
            PeerState state = peerState.get(peer);
            if (state != null) {
                state.alive = true;
                state.lastSeenMillis = Instant.now().toEpochMilli();
            }
        }
    }

    private void markDead(String peer) {
        synchronized (peerState) {
            PeerState state = peerState.get(peer);
            if (state != null) {
                state.alive = false;
            }
        }
    }

    private static int sha256Modulo(String key, int modulus) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(key.getBytes(StandardCharsets.UTF_8));
            return new BigInteger(1, bytes).mod(BigInteger.valueOf(modulus)).intValue();
        } catch (Exception exc) {
            throw new IllegalStateException(exc);
        }
    }

    private static int compareVersions(Version left, Version right) {
        if (left == null && right == null) {
            return 0;
        }
        if (left == null) {
            return -1;
        }
        if (right == null) {
            return 1;
        }
        int counterCompare = Long.compare(left.counter, right.counter);
        if (counterCompare != 0) {
            return counterCompare;
        }
        return left.node.compareTo(right.node);
    }

    private static List<Map<String, Object>> recordsToMaps(List<Record> records) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Record record : records) {
            result.add(record.toMap());
        }
        return result;
    }

    private Map<String, Object> readJson(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (bytes.length == 0) {
            return new LinkedHashMap<>();
        }
        return asMap(Json.parse(new String(bytes, StandardCharsets.UTF_8)));
    }

    private static void sendJson(HttpExchange exchange, int status, Map<String, Object> body) throws IOException {
        byte[] bytes = Json.stringify(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    private static Map<String, List<String>> parseQuery(String raw) {
        Map<String, List<String>> result = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return result;
        }
        for (String part : raw.split("&")) {
            String[] pieces = part.split("=", 2);
            String key = decodePath(pieces[0]);
            String value = pieces.length > 1 ? decodePath(pieces[1]) : "";
            result.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }
        return result;
    }

    private static String decodePath(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static String encodePath(String value) {
        return java.net.URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        if (value == null) {
            return new LinkedHashMap<>();
        }
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> asList(Object value) {
        if (value == null) {
            return List.of();
        }
        return (List<Object>) value;
    }

    private static Map<String, String> parsePeers(String spec) {
        Map<String, String> result = new LinkedHashMap<>();
        for (String item : spec.split(",")) {
            if (item.isBlank()) {
                continue;
            }
            String[] pieces = item.split("=", 2);
            if (pieces.length != 2) {
                throw new IllegalArgumentException("peer entries must be NODE_ID=http://host:port");
            }
            result.put(pieces[0].trim(), pieces[1].trim().replaceAll("/+$", ""));
        }
        return result;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + args[i]);
                }
                result.put(args[i], args[++i]);
            }
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> parsed = parseArgs(args);
        String nodeId = require(parsed, "--node-id");
        String bind = parsed.getOrDefault("--bind", "127.0.0.1");
        int port = Integer.parseInt(require(parsed, "--port"));
        Map<String, String> peers = parsePeers(require(parsed, "--peers"));
        Path dataDir = Path.of(require(parsed, "--data-dir"));
        int replicationFactor = Integer.parseInt(parsed.getOrDefault("--replication-factor", "0"));
        int requiredAcks = Integer.parseInt(parsed.getOrDefault("--required-acks", "2"));
        KvNode node = new KvNode(nodeId, bind, port, peers, dataDir, replicationFactor, requiredAcks, 1.5);
        node.start();
    }

    private static String require(Map<String, String> args, String name) {
        if (!args.containsKey(name)) {
            throw new IllegalArgumentException("missing " + name);
        }
        return args.get(name);
    }

    private static final class PeerState {
        final String url;
        boolean alive = true;
        long lastSeenMillis = 0;

        PeerState(String url) {
            this.url = url;
        }
    }

    private static final class Response {
        final int status;
        final Map<String, Object> body;

        Response(int status, Map<String, Object> body) {
            this.status = status;
            this.body = body;
        }
    }

    private static final class Version {
        final long counter;
        final String node;

        Version(long counter, String node) {
            this.counter = counter;
            this.node = node;
        }

        Map<String, Object> toMap() {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("counter", counter);
            body.put("node", node);
            return body;
        }

        static Version fromMap(Map<String, Object> value) {
            return new Version(((Number) value.get("counter")).longValue(), String.valueOf(value.get("node")));
        }
    }

    private static final class Record {
        final String key;
        final String value;
        final boolean deleted;
        final Version version;
        final String origin;
        final double timestamp;
        long seq;

        Record(String key, String value, boolean deleted, Version version, String origin, double timestamp) {
            this.key = key;
            this.value = value;
            this.deleted = deleted;
            this.version = version;
            this.origin = origin;
            this.timestamp = timestamp;
        }

        Map<String, Object> toMap() {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("key", key);
            body.put("value", value);
            body.put("deleted", deleted);
            body.put("version", version.toMap());
            body.put("origin", origin);
            body.put("timestamp", timestamp);
            if (seq > 0) {
                body.put("seq", seq);
            }
            return body;
        }

        static Record fromMap(Map<String, Object> body) {
            Record record = new Record(
                    String.valueOf(body.get("key")),
                    body.get("value") == null ? null : String.valueOf(body.get("value")),
                    Boolean.TRUE.equals(body.get("deleted")),
                    Version.fromMap(asMap(body.get("version"))),
                    body.get("origin") == null ? String.valueOf(asMap(body.get("version")).get("node")) : String.valueOf(body.get("origin")),
                    body.get("timestamp") == null ? Instant.now().toEpochMilli() / 1000.0 : ((Number) body.get("timestamp")).doubleValue()
            );
            if (body.get("seq") instanceof Number) {
                record.seq = ((Number) body.get("seq")).longValue();
            }
            return record;
        }
    }

    private static final class LocalStore {
        private final Path file;
        private final String nodeId;
        private final Map<String, Record> records = new LinkedHashMap<>();
        private final List<Record> ops = new ArrayList<>();
        private long counter = 0;

        LocalStore(Path dataDir, String nodeId) throws IOException {
            this.nodeId = nodeId;
            Files.createDirectories(dataDir);
            this.file = dataDir.resolve("store.tsv");
            load();
        }

        synchronized Record localPut(String key, String value) {
            Record record = new Record(key, value, false, nextVersion(), nodeId, Instant.now().toEpochMilli() / 1000.0);
            applyRecord(record, true);
            return record;
        }

        synchronized Record localDelete(String key) {
            Record record = new Record(key, null, true, nextVersion(), nodeId, Instant.now().toEpochMilli() / 1000.0);
            applyRecord(record, true);
            return record;
        }

        synchronized boolean applyRecord(Record record, boolean append) {
            Record current = records.get(record.key);
            if (current != null && compareVersions(record.version, current.version) <= 0) {
                return false;
            }
            records.put(record.key, record);
            counter = Math.max(counter, record.version.counter);
            if (append) {
                record.seq = ops.size() + 1L;
                ops.add(record);
                append(record);
            }
            return true;
        }

        synchronized Record get(String key) {
            return records.get(key);
        }

        synchronized List<String> visibleKeys() {
            List<String> keys = new ArrayList<>();
            for (Record record : records.values()) {
                if (!record.deleted) {
                    keys.add(record.key);
                }
            }
            Collections.sort(keys);
            return keys;
        }

        synchronized List<Record> opsSince(long since) {
            List<Record> result = new ArrayList<>();
            for (Record record : ops) {
                if (record.seq > since) {
                    result.add(record);
                }
            }
            return result;
        }

        synchronized Map<String, Object> stats() {
            int visible = 0;
            for (Record record : records.values()) {
                if (!record.deleted) {
                    visible++;
                }
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("records", records.size());
            body.put("visibleKeys", visible);
            body.put("logSize", ops.size());
            body.put("maxSeq", ops.size());
            body.put("filePath", file.toString());
            return body;
        }

        private Version nextVersion() {
            counter++;
            return new Version(counter, nodeId);
        }

        private void load() throws IOException {
            if (!Files.exists(file)) {
                return;
            }
            try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    Record record = decodeLine(line);
                    record.seq = ops.size() + 1L;
                    ops.add(record);
                    Record current = records.get(record.key);
                    if (current == null || compareVersions(record.version, current.version) > 0) {
                        records.put(record.key, record);
                    }
                    counter = Math.max(counter, record.version.counter);
                }
            }
        }

        private void append(Record record) {
            try {
                Files.writeString(
                        file,
                        encodeLine(record) + System.lineSeparator(),
                        StandardCharsets.UTF_8,
                        Files.exists(file)
                                ? new java.nio.file.OpenOption[]{java.nio.file.StandardOpenOption.APPEND}
                                : new java.nio.file.OpenOption[]{java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND}
                );
            } catch (IOException exc) {
                throw new IllegalStateException(exc);
            }
        }

        private static String encodeLine(Record record) {
            return b64(record.key)
                    + "\t" + (record.value == null ? "-" : b64(record.value))
                    + "\t" + record.deleted
                    + "\t" + record.version.counter
                    + "\t" + b64(record.version.node)
                    + "\t" + b64(record.origin)
                    + "\t" + record.timestamp;
        }

        private static Record decodeLine(String line) {
            String[] parts = line.split("\t", -1);
            return new Record(
                    unb64(parts[0]),
                    parts[1].equals("-") ? null : unb64(parts[1]),
                    Boolean.parseBoolean(parts[2]),
                    new Version(Long.parseLong(parts[3]), unb64(parts[4])),
                    unb64(parts[5]),
                    Double.parseDouble(parts[6])
            );
        }

        private static String b64(String value) {
            return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }

        private static String unb64(String value) {
            return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
        }
    }

    private static final class Json {
        static Object parse(String input) {
            return new Parser(input).parse();
        }

        static String stringify(Object value) {
            StringBuilder out = new StringBuilder();
            write(value, out);
            return out.toString();
        }

        private static void write(Object value, StringBuilder out) {
            if (value == null) {
                out.append("null");
            } else if (value instanceof String) {
                writeString((String) value, out);
            } else if (value instanceof Number || value instanceof Boolean) {
                out.append(value);
            } else if (value instanceof Map<?, ?> map) {
                out.append('{');
                boolean first = true;
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (!first) {
                        out.append(',');
                    }
                    writeString(String.valueOf(entry.getKey()), out);
                    out.append(':');
                    write(entry.getValue(), out);
                    first = false;
                }
                out.append('}');
            } else if (value instanceof Iterable<?> iterable) {
                out.append('[');
                boolean first = true;
                for (Object item : iterable) {
                    if (!first) {
                        out.append(',');
                    }
                    write(item, out);
                    first = false;
                }
                out.append(']');
            } else {
                writeString(String.valueOf(value), out);
            }
        }

        private static void writeString(String value, StringBuilder out) {
            out.append('"');
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                switch (c) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> out.append(c);
                }
            }
            out.append('"');
        }

        private static final class Parser {
            private final String input;
            private int pos = 0;

            Parser(String input) {
                this.input = input;
            }

            Object parse() {
                skip();
                Object value = value();
                skip();
                return value;
            }

            private Object value() {
                skip();
                if (peek() == '{') {
                    return object();
                }
                if (peek() == '[') {
                    return array();
                }
                if (peek() == '"') {
                    return string();
                }
                if (input.startsWith("true", pos)) {
                    pos += 4;
                    return Boolean.TRUE;
                }
                if (input.startsWith("false", pos)) {
                    pos += 5;
                    return Boolean.FALSE;
                }
                if (input.startsWith("null", pos)) {
                    pos += 4;
                    return null;
                }
                return number();
            }

            private Map<String, Object> object() {
                expect('{');
                Map<String, Object> result = new LinkedHashMap<>();
                skip();
                if (peek() == '}') {
                    pos++;
                    return result;
                }
                while (true) {
                    String key = string();
                    skip();
                    expect(':');
                    result.put(key, value());
                    skip();
                    if (peek() == '}') {
                        pos++;
                        return result;
                    }
                    expect(',');
                }
            }

            private List<Object> array() {
                expect('[');
                List<Object> result = new ArrayList<>();
                skip();
                if (peek() == ']') {
                    pos++;
                    return result;
                }
                while (true) {
                    result.add(value());
                    skip();
                    if (peek() == ']') {
                        pos++;
                        return result;
                    }
                    expect(',');
                }
            }

            private String string() {
                expect('"');
                StringBuilder out = new StringBuilder();
                while (pos < input.length()) {
                    char c = input.charAt(pos++);
                    if (c == '"') {
                        return out.toString();
                    }
                    if (c == '\\') {
                        char escaped = input.charAt(pos++);
                        switch (escaped) {
                            case '"' -> out.append('"');
                            case '\\' -> out.append('\\');
                            case '/' -> out.append('/');
                            case 'b' -> out.append('\b');
                            case 'f' -> out.append('\f');
                            case 'n' -> out.append('\n');
                            case 'r' -> out.append('\r');
                            case 't' -> out.append('\t');
                            case 'u' -> {
                                String hex = input.substring(pos, pos + 4);
                                out.append((char) Integer.parseInt(hex, 16));
                                pos += 4;
                            }
                            default -> out.append(escaped);
                        }
                    } else {
                        out.append(c);
                    }
                }
                throw new IllegalArgumentException("unterminated string");
            }

            private Number number() {
                int start = pos;
                while (pos < input.length()) {
                    char c = input.charAt(pos);
                    if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                        pos++;
                    } else {
                        break;
                    }
                }
                String token = input.substring(start, pos);
                if (token.contains(".") || token.contains("e") || token.contains("E")) {
                    return Double.parseDouble(token);
                }
                return Long.parseLong(token);
            }

            private void skip() {
                while (pos < input.length() && Character.isWhitespace(input.charAt(pos))) {
                    pos++;
                }
            }

            private char peek() {
                return pos >= input.length() ? '\0' : input.charAt(pos);
            }

            private void expect(char c) {
                skip();
                if (peek() != c) {
                    throw new IllegalArgumentException("expected " + c + " at position " + pos);
                }
                pos++;
            }
        }
    }
}
