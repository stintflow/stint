package io.stintflow.a2a;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * An HMAC-SHA256 signature of a push body, for agents that sign their webhooks instead of presenting the token of the task
 * (the Hermes Agent documents this scheme; SDD 4.8 and 4.12, item 8a). The header that carries the signature and its exact
 * encoding are not stated by that page, so the caller passes the signature as hex and the host decides the header name.
 * The comparison takes the same time whatever the input.
 */
public final class HmacPushSignature {

    private HmacPushSignature() {
    }

    public static String sign(String secret, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(body));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 is not available", e);
        }
    }

    /** @param signatureHex the signature as the peer sent it, with or without a {@code sha256=} prefix */
    public static boolean verify(String secret, byte[] body, String signatureHex) {
        if (secret == null || secret.isEmpty() || signatureHex == null) {
            return false;
        }
        String given = signatureHex.startsWith("sha256=") ? signatureHex.substring("sha256=".length()) : signatureHex;
        return MessageDigest.isEqual(sign(secret, body).getBytes(StandardCharsets.UTF_8),
                given.toLowerCase(java.util.Locale.ROOT).getBytes(StandardCharsets.UTF_8));
    }
}
