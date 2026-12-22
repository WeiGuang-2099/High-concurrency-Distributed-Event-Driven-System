package com.auction.notification.it.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * A push client that sends exactly the frames it is told to, over the transport the browser
 * uses: SockJS on a WebSocket, through the service's real endpoint.
 *
 * <p>Spring's {@code WebSocketStompClient} cannot play a client that does not follow the rules.
 * It always opens with {@code CONNECT}, sends nothing until the server has answered, and offers
 * no way to choose the verb of a frame, so the holes this is here to test for are the ones it
 * cannot reach. Its {@code SockJsClient} picks the session id itself, which is one more thing a
 * client is free to choose, so the little SockJS there is on a WebSocket is spoken here by hand.
 */
public final class RawStompClient extends TextWebSocketHandler implements AutoCloseable {

    /** A frame the server sent. */
    public record Frame(String command, Map<String, String> headers, String body) {

        public String header(String name) {
            return headers.get(name);
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final List<Frame> received = new CopyOnWriteArrayList<>();
    private volatile boolean closed;
    private WebSocketSession socket;

    private RawStompClient() {
    }

    /** Opens a connection and stops there: nobody has said who they are yet. */
    public static RawStompClient open(int port) {
        return open(port, UUID.randomUUID().toString());
    }

    /**
     * The same under a SockJS session id of the caller's choosing. The id is part of the URL, so
     * a client can ask for any, one that has been used before included.
     */
    public static RawStompClient open(int port, String sessionId) {
        RawStompClient client = new RawStompClient();
        String url = "ws://localhost:" + port + "/ws/notifications/000/" + sessionId + "/websocket";
        try {
            client.socket = new StandardWebSocketClient().execute(client, url).get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("The push endpoint did not accept a connection", e);
        }
        return client;
    }

    /** The text of one STOMP frame. Header lines are written as {@code name:value}. */
    public static String frame(String verb, List<String> headerLines, String body) {
        return verb + "\n" + String.join("\n", headerLines) + "\n\n" + body + "\0";
    }

    /** Sends the frames as one WebSocket message, however many there are. */
    public void send(String... frames) {
        try {
            socket.sendMessage(new TextMessage(JSON.writeValueAsString(List.of(String.join("", frames)))));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Everything received so far, oldest first. */
    public List<Frame> received() {
        return List.copyOf(received);
    }

    public List<Frame> received(String command) {
        return received.stream().filter(frame -> frame.command().equals(command)).toList();
    }

    public boolean isClosed() {
        return closed;
    }

    /** SockJS says "o" when it opens, "h" to keep alive, "c[...]" before it closes, and "a[...]" with messages. */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) throws IOException {
        String payload = message.getPayload();
        if (payload.startsWith("a")) {
            for (String frame : JSON.readValue(payload.substring(1), String[].class)) {
                received.add(parse(frame));
            }
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        closed = true;
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Frame parse(String raw) {
        int headEnd = raw.indexOf("\n\n");
        if (headEnd < 0) {
            return new Frame("HEARTBEAT", Map.of(), raw);
        }
        String[] lines = raw.substring(0, headEnd).split("\n");
        Map<String, String> headers = new LinkedHashMap<>();
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            headers.put(lines[i].substring(0, colon), lines[i].substring(colon + 1));
        }
        int bodyEnd = raw.endsWith("\0") ? raw.length() - 1 : raw.length();
        return new Frame(lines[0], headers, raw.substring(headEnd + 2, bodyEnd));
    }
}
