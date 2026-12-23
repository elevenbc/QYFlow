package com.qyflow.engine.nodes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import okhttp3.*;
import org.springframework.stereotype.Component;
import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
public class HttpToolNodeHandler implements NodeHandler {
    private static final int MAX_BODY_BYTES = 1024 * 1024;
    private final ObjectMapper mapper;
    private final OkHttpClient client;
    private final boolean allowLoopback;

    public HttpToolNodeHandler(ObjectMapper mapper, EngineProperties properties) {
        this.mapper = mapper;
        this.allowLoopback = properties.allowLoopbackTools();
        client = new OkHttpClient.Builder().proxy(Proxy.NO_PROXY).followRedirects(false).followSslRedirects(false)
                .dns(host -> {
                    List<InetAddress> addresses = Dns.SYSTEM.lookup(host);
                    for (InetAddress address : addresses) validateAddress(address);
                    return addresses;
                }).build();
    }
    public NodeType supportedType() { return NodeType.HTTP_TOOL; }

    public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
        String url = ctx.templates().text(node.config().get("url"));
        String method = NodeConfig.text(node.config(), "method", "GET").toUpperCase(Locale.ROOT);
        if (!Set.of("GET", "POST").contains(method)) throw new IllegalArgumentException("HTTP method must be GET or POST");
        if (url.startsWith("mock-tool://")) {
            String content = "Mock tool result for " + url.substring("mock-tool://".length());
            return NodeResult.success(Map.of("statusCode", 200, "content", content, "output", content), content);
        }
        HttpUrl parsed = HttpUrl.parse(url);
        if (parsed == null || !parsed.username().isEmpty() || !parsed.password().isEmpty()) {
            throw new IllegalArgumentException("A valid HTTP(S) URL without credentials is required");
        }
        // Validate literals and DNS answers again inside OkHttp's resolver to prevent rebinding.
        for (InetAddress address : InetAddress.getAllByName(parsed.host())) validateAddress(address);
        Request.Builder request = new Request.Builder().url(parsed);
        Map<String, Object> headers = NodeConfig.map(ctx.templates().resolve(node.config().get("headers")));
        for (var header : headers.entrySet()) {
            if (Set.of("host", "connection", "content-length", "transfer-encoding").contains(header.getKey().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("Restricted HTTP header: " + header.getKey());
            }
            request.header(header.getKey(), Objects.toString(header.getValue(), ""));
        }
        if (method.equals("POST")) {
            Object value = ctx.templates().resolve(node.config().getOrDefault("body", Map.of()));
            String body = value instanceof String string ? string : mapper.writeValueAsString(value);
            request.post(RequestBody.create(body, MediaType.get("application/json")));
        } else request.get();
        int timeout = NodeConfig.integer(node.config(), "timeoutMs", node.timeoutMs() == null ? 10000 : node.timeoutMs());
        Call call = client.newBuilder().callTimeout(timeout, TimeUnit.MILLISECONDS).build().newCall(request.build());
        try (AutoCloseable hook = ctx.cancellation().onCancel(call::cancel); Response response = call.execute()) {
            if (!response.isSuccessful()) return NodeResult.failed("Tool HTTP " + response.code());
            byte[] bytes = response.body() == null ? new byte[0] : response.body().byteStream().readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) return NodeResult.failed("Tool response exceeds 1 MiB");
            String content = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            Object output;
            try { output = mapper.readValue(content, Object.class); }
            catch (IOException ignored) { output = content; }
            Map<String, Object> outputs = new LinkedHashMap<>();
            outputs.put("statusCode", response.code());
            outputs.put("content", content);
            outputs.put("output", output);
            return NodeResult.success(outputs, content);
        }
    }

    private void validateAddress(InetAddress address) throws UnknownHostException {
        byte[] bytes = address.getAddress();
        boolean uniqueLocal = bytes.length == 16 && (bytes[0] & 0xfe) == 0xfc;
        boolean sharedIpv4 = bytes.length == 4 && (bytes[0] & 255) == 100 && (bytes[1] & 0xc0) == 64;
        boolean reservedIpv4 = bytes.length == 4 && ((bytes[0] & 255) == 0 || (bytes[0] & 255) >= 224);
        if (address.isLoopbackAddress() && allowLoopback) return;
        if (address.isAnyLocalAddress() || address.isLoopbackAddress() || address.isLinkLocalAddress()
                || address.isSiteLocalAddress() || address.isMulticastAddress() || uniqueLocal || sharedIpv4 || reservedIpv4) {
            throw new UnknownHostException("Tool address is prohibited");
        }
    }
}

