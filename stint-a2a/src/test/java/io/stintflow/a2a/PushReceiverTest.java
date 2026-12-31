package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

/** SDD 4.8, RF3, RF11: the push route accepts only the task it waits for, with the token it handed out. */
class PushReceiverTest {

    @Test
    void the_right_token_for_a_waited_task_completes_it() {
        PushReceiver receiver = new PushReceiver();
        CompletableFuture<RemoteTask> waiting = receiver.expect("t-1", "tok");

        PushReceiver.Status status = receiver.receive("tok", FakeA2a.completed("t-1", "{\"verdict\":\"ok\"}"));

        assertThat(status).isEqualTo(PushReceiver.Status.ACCEPTED);
        assertThat(waiting.join().state()).isEqualTo("completed");
        assertThat(waiting.join().data().path("verdict").asText()).isEqualTo("ok");
    }

    @Test
    void a_wrong_or_missing_token_is_unauthorized_and_changes_nothing() {
        PushReceiver receiver = new PushReceiver();
        CompletableFuture<RemoteTask> waiting = receiver.expect("t-1", "tok");

        assertThat(receiver.receive("other", FakeA2a.task("t-1", "completed"))).isEqualTo(PushReceiver.Status.UNAUTHORIZED);
        assertThat(receiver.receive(null, FakeA2a.task("t-1", "completed"))).isEqualTo(PushReceiver.Status.UNAUTHORIZED);
        assertThat(waiting).isNotDone();
    }

    @Test
    void a_task_nobody_waits_for_is_unknown() {
        assertThat(new PushReceiver().receive("tok", FakeA2a.task("t-9", "completed")))
                .isEqualTo(PushReceiver.Status.UNKNOWN_TASK);
    }

    @Test
    void a_push_is_taken_once() {
        PushReceiver receiver = new PushReceiver();
        receiver.expect("t-1", "tok");

        receiver.receive("tok", FakeA2a.task("t-1", "completed"));

        assertThat(receiver.receive("tok", FakeA2a.task("t-1", "completed"))).isEqualTo(PushReceiver.Status.UNKNOWN_TASK);
    }
}
