package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.8 and 4.12 (8a): a push signed with HMAC-SHA256 is taken only with the right signature over the raw body. */
class HmacPushSignatureTest {

    private static final byte[] BODY = "{\"task\":{\"id\":\"t-1\",\"status\":{\"state\":\"completed\"}}}".getBytes(StandardCharsets.UTF_8);

    @Test
    void a_signature_verifies_with_the_same_secret_and_body_only() {
        String signature = HmacPushSignature.sign("secret", BODY);

        assertThat(HmacPushSignature.verify("secret", BODY, signature)).isTrue();
        assertThat(HmacPushSignature.verify("secret", BODY, "sha256=" + signature)).isTrue();
        assertThat(HmacPushSignature.verify("other", BODY, signature)).isFalse();
        assertThat(HmacPushSignature.verify("secret", "{}".getBytes(StandardCharsets.UTF_8), signature)).isFalse();
        assertThat(HmacPushSignature.verify("secret", BODY, null)).isFalse();
        assertThat(HmacPushSignature.verify("", BODY, signature)).isFalse();
    }

    @Test
    void a_signed_push_completes_the_waited_task_once() {
        PushReceiver receiver = new PushReceiver();
        CompletableFuture<RemoteTask> waiting = receiver.expect("t-1", "unused-token");
        JsonNode body = Json.read(BODY);
        String signature = HmacPushSignature.sign("secret", BODY);

        assertThat(receiver.receiveSigned("secret", "bad", BODY, body)).isEqualTo(PushReceiver.Status.UNAUTHORIZED);
        assertThat(waiting).isNotDone();
        assertThat(receiver.receiveSigned("secret", signature, BODY, body)).isEqualTo(PushReceiver.Status.ACCEPTED);
        assertThat(waiting.join().state()).isEqualTo("completed");
        assertThat(receiver.receiveSigned("secret", signature, BODY, body)).isEqualTo(PushReceiver.Status.UNKNOWN_TASK);
    }
}
