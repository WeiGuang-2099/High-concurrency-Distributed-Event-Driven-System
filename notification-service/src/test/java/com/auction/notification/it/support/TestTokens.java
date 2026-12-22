package com.auction.notification.it.support;

import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;

/**
 * Mints JWTs with the development keystore user-service signs with, carrying the claims its
 * JwtTokenProvider issues, so the verification that runs is the real one against the
 * certificate config-repo/ ships.
 */
public final class TestTokens {

    public static final String ISSUER = "auction-platform";

    private static final PrivateKey SIGNING_KEY = loadSigningKey();

    private TestTokens() {
    }

    public static String mint(long userId) {
        return sign(SIGNING_KEY, String.valueOf(userId), ISSUER, Instant.now().plusSeconds(3600));
    }

    /** For the tokens that must be refused: another key, another issuer, a past expiry, nobody's name. */
    public static String sign(PrivateKey key, String subject, String issuer, Instant expiry) {
        try {
            JWTClaimsSet claims = new JWTClaimsSet.Builder()
                    .subject(subject)
                    .claim("username", "u" + subject)
                    .claim("roles", "USER")
                    .claim("jti", UUID.randomUUID().toString().replace("-", ""))
                    .issuer(issuer)
                    .issueTime(new Date())
                    .expirationTime(Date.from(expiry))
                    .build();
            SignedJWT jwt = new SignedJWT(
                    new JWSHeader.Builder(JWSAlgorithm.RS256).type(JOSEObjectType.JWT).build(), claims);
            jwt.sign(new RSASSASigner(key));
            return jwt.serialize();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to mint test JWT", e);
        }
    }

    /** The key user-service signs with. */
    public static PrivateKey signingKey() {
        return SIGNING_KEY;
    }

    private static PrivateKey loadSigningKey() {
        // Relative to the module directory, which is where Maven runs the tests.
        Path keystore = Path.of("../user-service/src/main/resources/keys/jwt-keystore.p12");
        try (InputStream in = Files.newInputStream(keystore)) {
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            keyStore.load(in, "auction2024".toCharArray());
            return (PrivateKey) keyStore.getKey("jwt-key", "auction2024".toCharArray());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load user-service JWT keystore", e);
        }
    }
}
