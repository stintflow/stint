package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;

import org.junit.jupiter.api.Test;

import io.stintflow.wire.Json;

/** SDD 4.8, RF2, RF4, RF11: the A2A client — SendMessage with a DataPart, GetTask, CancelTask, the token of the peer. */
class A2aClientTest {

    @Test
    void send_message_carries_the_input_as_a_data_part_never_as_text_and_the_bearer_of_the_peer() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> FakeA2a.task("t-1", "working"));

            RemoteTask task = new A2aClient().send(remote.rpc(), Json.obj().put("conflict", "c-9"), null,
                    new PushTarget(URI.create("https://stint.example/push"), "push-token"), "peer-token");

            assertThat(task.id()).isEqualTo("t-1");
            assertThat(task.state()).isEqualTo("working");
            var request = remote.calls("SendMessage").get(0);
            var message = request.path("params").path("message");
            assertThat(message.path("parts").get(0).path("kind").asText()).isEqualTo("data");
            assertThat(message.path("parts").get(0).path("data").path("conflict").asText()).isEqualTo("c-9");
            assertThat(message.path("parts").toString()).doesNotContain("\"text\"");
            assertThat(message.has("taskId")).isFalse();
            assertThat(request.path("params").path("configuration").path("pushNotificationConfig").path("url").asText())
                    .isEqualTo("https://stint.example/push");
            assertThat(remote.authorizations).containsExactly("Bearer peer-token");
        }
    }

    @Test
    void an_answer_to_input_required_goes_on_the_same_task() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> FakeA2a.task("t-1", "working"));

            new A2aClient().send(remote.rpc(), Json.obj().put("answer", "yes"), "t-1", null, "tok");

            assertThat(remote.calls("SendMessage").get(0).path("params").path("message").path("taskId").asText())
                    .isEqualTo("t-1");
            assertThat(remote.calls("SendMessage").get(0).path("params").has("configuration")).isFalse();
        }
    }

    @Test
    void the_states_the_artifact_and_the_question_are_read_from_the_task() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> switch (params.path("id").asText()) {
                case "done" -> FakeA2a.completed("done", "{\"verdict\":\"ok\"}");
                default -> FakeA2a.inputRequired("ask", "{\"question\":\"which one?\"}");
            });

            RemoteTask done = new A2aClient().get(remote.rpc(), "done", "tok");
            RemoteTask ask = new A2aClient().get(remote.rpc(), "ask", "tok");

            assertThat(done.state()).isEqualTo("completed");
            assertThat(done.data().path("verdict").asText()).isEqualTo("ok");
            assertThat(ask.state()).isEqualTo("input-required");
            assertThat(ask.question().path("question").asText()).isEqualTo("which one?");
        }
    }

    @Test
    void cancel_task_is_sent_with_the_task_id() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> FakeA2a.task("t-1", "canceled"));

            new A2aClient().cancel(remote.rpc(), "t-1", "tok");

            assertThat(remote.calls("CancelTask").get(0).path("params").path("id").asText()).isEqualTo("t-1");
        }
    }

    @Test
    void a_json_rpc_error_is_an_exception_with_the_message_of_the_remote() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> Json.obj().put("__error", "no such skill"));

            assertThatThrownBy(() -> new A2aClient().get(remote.rpc(), "t", "tok")).isInstanceOf(A2aException.class)
                    .hasMessageContaining("no such skill");
        }
    }

    @Test
    void the_card_is_fetched_from_its_url() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            assertThat(new A2aClient().card(remote.cardUri()).path("name").asText()).isEqualTo("ops-claw");
        }
    }
}
