package com.example.p2pshare;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class SignalingHandler extends TextWebSocketHandler {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, Map<String, WebSocketSession>> rooms = new ConcurrentHashMap<>();
    private final Map<String, String> sessionRoomMap = new ConcurrentHashMap<>();

    @Override
    protected void handleTextMessage(WebSocketSession rawSession, TextMessage message) throws Exception {
        String payload = message.getPayload();

        if ("\"PING\"".equals(payload) || "PING".equals(payload)) {
            WebSocketSession safeSession = getOrWrapSession(rawSession);
            if (safeSession.isOpen()) {
                safeSession.sendMessage(new TextMessage("{\"type\":\"PONG\"}"));
            }
            return;
        }

        JsonNode json = objectMapper.readTree(payload);
        String type = json.has("type") ? json.get("type").asText() : "";

        if ("PING".equalsIgnoreCase(type)) {
            WebSocketSession safeSession = getOrWrapSession(rawSession);
            if (safeSession.isOpen()) {
                safeSession.sendMessage(new TextMessage("{\"type\":\"PONG\"}"));
            }
            return;
        }

        String roomId = json.has("roomId") ? json.get("roomId").asText() : null;
        if (roomId == null || roomId.isBlank()) {
            return;
        }

        WebSocketSession safeSession = getOrWrapSession(rawSession);
        rooms.computeIfAbsent(roomId, k -> new ConcurrentHashMap<>()).put(rawSession.getId(), safeSession);
        sessionRoomMap.put(rawSession.getId(), roomId);

        Map<String, WebSocketSession> roomPeers = rooms.get(roomId);
        if (roomPeers != null) {
            for (Map.Entry<String, WebSocketSession> entry : roomPeers.entrySet()) {
                if (!entry.getKey().equals(rawSession.getId())) {
                    WebSocketSession peer = entry.getValue();
                    if (peer.isOpen()) {
                        try {
                            peer.sendMessage(new TextMessage(payload));
                        } catch (IOException ignored) {
                        }
                    }
                }
            }
        }
    }

    private WebSocketSession getOrWrapSession(WebSocketSession session) {
        String roomId = sessionRoomMap.get(session.getId());
        if (roomId != null && rooms.containsKey(roomId) && rooms.get(roomId).containsKey(session.getId())) {
            return rooms.get(roomId).get(session.getId());
        }
        return new ConcurrentWebSocketSessionDecorator(session, 10_000, 512 * 1024);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        cleanupSession(session.getId());
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        cleanupSession(session.getId());
    }

    private void cleanupSession(String sessionId) {
        String roomId = sessionRoomMap.remove(sessionId);
        if (roomId != null) {
            Map<String, WebSocketSession> roomPeers = rooms.get(roomId);
            if (roomPeers != null) {
                roomPeers.remove(sessionId);
                if (roomPeers.isEmpty()) {
                    rooms.remove(roomId);
                }
            }
        }
    }
}
