package com.auction.notification.config;

import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jwt.SignedJWT;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.SimpMessageType;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.stereotype.Component;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.Assert;
import org.springframework.util.PathMatcher;

import java.io.ByteArrayInputStream;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPublicKey;
import java.util.Map;

/**
 * Decides what a push client may do. The gateway lets anyone reach this endpoint, because a
 * browser cannot attach an Authorization header to a WebSocket handshake. That leaves the
 * frames as the only place to stop a client, and every frame a client sends passes through here.
 *
 * <p>The channel is one-way: a client opens a session with a valid token and then listens to
 * the topics it names, each in full and under {@code /topic/}. A frame that is not on the list
 * below is refused, which Spring turns into an ERROR frame and a closed connection.
 *
 * <p>The list goes by message type, not by STOMP verb, because the type is what Spring acts on
 * and more than one verb can have the same one. STOMP opens a session exactly as CONNECT does.
 * The server's own MESSAGE verb, which the decoder accepts from a client, is broadcast exactly
 * as SEND is. A rule for one verb lets its twin through.
 *
 * <p>Do not count on a refusal to stop what comes after it. Spring closes the connection and
 * then goes on to the next frame in the same WebSocket message. The broker broadcasts a message
 * without asking whether its session was ever opened. And nothing would end a session opened
 * after its connection had closed: it would stay subscribed, and the next client to connect
 * under its id, which is the client's to choose, would be signed in without a token.
 */
@Component
public class WebSocketAuthInterceptor implements ChannelInterceptor {

    private static final Logger log = LoggerFactory.getLogger(WebSocketAuthInterceptor.class);

    /** Marks a session that a DISCONNECT has ended. The session's attributes outlast its connection. */
    private static final String ENDED = WebSocketAuthInterceptor.class.getName() + ".ENDED";

    /** The same kind the simple broker uses, so that both agree on what is a pattern. */
    private static final PathMatcher TOPIC_MATCHER = new AntPathMatcher();

    private final JwtProperties jwtProperties;
    private RSASSAVerifier verifier;

    public WebSocketAuthInterceptor(JwtProperties jwtProperties) {
        this.jwtProperties = jwtProperties;
    }

    @PostConstruct
    public void init() {
        try {
            String publicKeyPem = jwtProperties.getPublicKey();
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            X509Certificate cert = (X509Certificate) cf.generateCertificate(
                    new ByteArrayInputStream(publicKeyPem.getBytes()));
            RSAPublicKey publicKey = (RSAPublicKey) cert.getPublicKey();
            this.verifier = new RSASSAVerifier(publicKey);
            log.info("Notification-service JWT public key loaded for WebSocket auth");
        } catch (Exception e) {
            throw new RuntimeException("Failed to load JWT public key for WebSocket auth", e);
        }
    }

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        StompHeaderAccessor accessor = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);
        Assert.state(accessor != null, "Not a STOMP frame");

        Map<String, Object> session = accessor.getSessionAttributes();
        boolean ended = session.containsKey(ENDED);

        switch (accessor.getMessageType()) {
            case CONNECT -> {
                if (ended) {
                    throw refused(accessor, "the session has ended");
                }
                String userId = authenticate(accessor);
                // Spring keeps this with the session and puts it on every later frame.
                accessor.setUser(() -> userId);
            }
            case SUBSCRIBE, UNSUBSCRIBE -> {
                if (ended || accessor.getUser() == null) {
                    throw refused(accessor, "the session is not signed in");
                }
                String destination = accessor.getDestination();
                // The server pushes under /topic/ and nowhere else. Spring knows more destinations:
                // it rewrites one under /user/ and hands it to the broker on a channel that this
                // class does not see, so what is checked here is not what the broker gets.
                // An UNSUBSCRIBE goes by the id of the subscription and names no destination.
                if (accessor.getMessageType() == SimpMessageType.SUBSCRIBE
                        && (destination == null || !destination.startsWith("/topic/"))) {
                    throw refused(accessor, "a subscription names a destination under /topic/");
                }
                // The broker holds a pattern against every topic the server pushes to, in the
                // thread that pushes, and a pattern may contain a regular expression. A bad one
                // stops the pushes for everyone, and the Kafka consumer behind them.
                if (TOPIC_MATCHER.isPattern(destination)) {
                    throw refused(accessor, "a subscription names one topic, not a pattern");
                }
            }
            // The client's own, or the one Spring sends when the connection is gone.
            case DISCONNECT -> session.put(ENDED, true);
            case HEARTBEAT -> {
                // Says nothing and changes nothing, so it is open to everyone.
            }
            default -> throw refused(accessor, "clients only listen on this channel");
        }

        return message;
    }

    private static IllegalArgumentException refused(StompHeaderAccessor frame, String why) {
        log.warn("WebSocket {} rejected: {}", frame.getCommand(), why);
        return new IllegalArgumentException(why);
    }

    /** Returns the id of the user the frame's token was issued to, or throws. */
    private String authenticate(StompHeaderAccessor accessor) {
        String token = accessor.getFirstNativeHeader("Authorization");
        if (token == null || !token.startsWith("Bearer ")) {
            log.warn("WebSocket CONNECT rejected: missing or invalid Authorization header");
            throw new IllegalArgumentException("Missing or invalid Authorization header");
        }

        token = token.substring(7);

        try {
            SignedJWT signedJWT = SignedJWT.parse(token);

            // Verify signature
            if (!signedJWT.verify(verifier)) {
                log.warn("WebSocket CONNECT rejected: invalid token signature");
                throw new IllegalArgumentException("Invalid token signature");
            }

            // Verify issuer
            String issuer = signedJWT.getJWTClaimsSet().getIssuer();
            if (!jwtProperties.getIssuer().equals(issuer)) {
                log.warn("WebSocket CONNECT rejected: invalid issuer");
                throw new IllegalArgumentException("Invalid token issuer");
            }

            // Verify expiration
            if (signedJWT.getJWTClaimsSet().getExpirationTime() != null &&
                    signedJWT.getJWTClaimsSet().getExpirationTime().getTime() < System.currentTimeMillis()) {
                log.warn("WebSocket CONNECT rejected: token expired");
                throw new IllegalArgumentException("Token expired");
            }

            String userId = signedJWT.getJWTClaimsSet().getSubject();
            if (userId == null) {
                log.warn("WebSocket CONNECT rejected: token names no user");
                throw new IllegalArgumentException("Token names no user");
            }

            log.debug("WebSocket CONNECT authenticated: userId={}", userId);
            return userId;

        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            log.warn("WebSocket CONNECT rejected: token parsing error", e);
            throw new IllegalArgumentException("Invalid token");
        }
    }
}
