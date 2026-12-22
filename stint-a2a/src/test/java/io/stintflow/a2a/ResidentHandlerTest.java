package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.AuditLog;
import io.stintflow.spi.ErrorInfo;
import io.stintflow.spi.Lineage;
import io.stintflow.spi.Sensitivity;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;

/** SDD 4.8, RF2–RF4, RF8, RF9, RF11, CA2–CA4: the resident participant as a task handler. */
class ResidentHandlerTest {

    private static final JsonNode SCHEMA = Json.read(("{\"type\":\"object\",\"required\":[\"verdict\"],"
            + "\"properties\":{\"verdict\":{\"type\":\"string\"}}}").getBytes(StandardCharsets.UTF_8));

    final List<AuditLog.AuditRecord> audit = new ArrayList<>();
    final AuditLog log = new AuditLog() {
        @Override
        public CompletionStage<Void> append(AuditRecord record) {
            audit.add(record);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<List<AuditRecord>> of(String instanceId) {
            return CompletableFuture.completedFuture(List.copyOf(audit));
        }
    };

    private ResidentSpec spec(FakeA2a remote, Duration pollEvery, boolean push) {
        return new ResidentSpec("ops-claw", remote.cardUri(), "triage-conflict", SCHEMA, Sensitivity.INTERNAL, pollEvery,
                push ? new PushTarget(URI.create("https://stint.example/push"), "push-token") : null, "peer-token");
    }

    private TaskContext ctx(Instant deadline, Sensitivity level) {
        return new TaskContext("triage", "i-1", "c-1", 1, Json.obj().put("conflict", "SECRET-CONFLICT"),
                new WorkflowRef("ns", "wf", "1.0.0"), "chain-1", new Lineage("chain-1", "cause-7", null, null), deadline, level,
                null);
    }

    private ErrorInfo failure(CompletionStage<JsonNode> stage) {
        try {
            stage.toCompletableFuture().join();
        } catch (CompletionException e) {
            return ((TaskFailure) e.getCause()).toErrorInfo();
        }
        throw new AssertionError("a failure was expected");
    }

    /** Script of GetTask answers, one after the other, the last repeating. */
    private static java.util.function.BiFunction<String, JsonNode, JsonNode> script(JsonNode first, JsonNode... then) {
        AtomicInteger gets = new AtomicInteger();
        return (method, params) -> {
            if (method.equals("SendMessage")) {
                return first;
            }
            if (method.equals("CancelTask")) {
                return FakeA2a.task("t-1", "canceled");
            }
            int i = gets.getAndIncrement();
            return then.length == 0 ? first : then[Math.min(i, then.length - 1)];
        };
    }

    @Test
    void the_task_is_polled_until_it_completes_and_the_artifact_is_the_result() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "submitted"), FakeA2a.task("t-1", "working"),
                    FakeA2a.completed("t-1", "{\"verdict\":\"escalate\"}")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            JsonNode result = handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture().join();

            assertThat(result.path("verdict").asText()).isEqualTo("escalate");
            assertThat(remote.authorizations).allMatch("Bearer peer-token"::equals);
            assertThat(remote.calls("SendMessage").get(0).path("params").path("message").path("parts").get(0).path("data")
                    .path("skill").asText()).isEqualTo("triage-conflict");
        }
    }

    /** CA2 */
    @Test
    void an_artifact_outside_the_schema_is_a_validation_error_without_content() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.completed("t-1", "{\"verdict\":7,\"leak\":\"SECRET-ANSWER\"}")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            ErrorInfo error = failure(handler.execute(ctx(null, Sensitivity.INTERNAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_VALIDATION);
            assertThat(error.detail()).contains("$.verdict").doesNotContain("SECRET-ANSWER");
        }
    }

    @Test
    void failed_rejected_and_canceled_become_the_error_categories_of_the_engine() throws Exception {
        for (var entry : java.util.Map.of("failed", ErrorInfo.TYPE_RUNTIME, "rejected",
                ErrorInfo.StandardType.AUTHORIZATION.uri(), "canceled", ErrorInfo.TYPE_RUNTIME).entrySet()) {
            try (FakeA2a remote = new FakeA2a()) {
                remote.answer(script(FakeA2a.task("t-1", entry.getKey())));
                ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(),
                        null, q -> CompletableFuture.completedFuture(Json.obj()), log);

                ErrorInfo error = failure(handler.execute(ctx(null, Sensitivity.INTERNAL)));

                assertThat(error.type()).as(entry.getKey()).isEqualTo(entry.getValue());
                assertThat(error.detail()).containsIgnoringCase(entry.getKey());
            }
        }
    }

    /** CA3 */
    @Test
    void input_required_asks_and_resumes_on_the_same_task() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            AtomicInteger sends = new AtomicInteger();
            remote.answer((method, params) -> {
                if (method.equals("SendMessage")) {
                    return sends.getAndIncrement() == 0 ? FakeA2a.inputRequired("t-1", "{\"question\":\"which module?\"}")
                            : FakeA2a.completed("t-1", "{\"verdict\":\"module-b\"}");
                }
                return FakeA2a.task("t-1", "working");
            });
            List<JsonNode> questions = new ArrayList<>();
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    question -> {
                        questions.add(question);
                        return CompletableFuture.completedFuture(Json.obj().put("answer", "module-b"));
                    }, log);

            JsonNode result = handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture().join();

            assertThat(result.path("verdict").asText()).isEqualTo("module-b");
            assertThat(questions.get(0).path("question").asText()).isEqualTo("which module?");
            var second = remote.calls("SendMessage").get(1).path("params").path("message");
            assertThat(second.path("taskId").asText()).isEqualTo("t-1");
            assertThat(second.path("parts").get(0).path("data").path("answer").asText()).isEqualTo("module-b");
        }
    }

    /** RF8 */
    @Test
    void data_above_the_ceiling_never_reaches_the_resident() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "working")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            ErrorInfo error = failure(handler.execute(ctx(null, Sensitivity.CONFIDENTIAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
            assertThat(remote.requests).isEmpty();
            assertThat(audit).extracting(AuditLog.AuditRecord::outcome).containsExactly("refused");
        }
    }

    /** RF3: with push the handler does not poll. */
    @Test
    void a_push_notification_completes_the_task_without_a_single_poll() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "working")));
            PushReceiver receiver = new PushReceiver();
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofSeconds(30), true), new A2aClient(),
                    receiver, q -> CompletableFuture.completedFuture(Json.obj()), log);

            CompletableFuture<JsonNode> result = handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture();
            while (remote.calls("SendMessage").isEmpty()) {
                Thread.sleep(10);
            }
            Thread.sleep(100);
            PushReceiver.Status status = receiver.receive("push-token", FakeA2a.completed("t-1", "{\"verdict\":\"pushed\"}"));

            assertThat(status).isEqualTo(PushReceiver.Status.ACCEPTED);
            assertThat(result.get(5, java.util.concurrent.TimeUnit.SECONDS).path("verdict").asText()).isEqualTo("pushed");
            assertThat(remote.calls("GetTask")).isEmpty();
        }
    }

    /** CA4 */
    @Test
    void cancelling_the_instance_cancels_the_remote_task() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "working")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            CompletableFuture<JsonNode> result = handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture();
            while (remote.calls("SendMessage").isEmpty()) {
                Thread.sleep(10);
            }
            handler.cancel("i-1");

            assertThat(failure(result).detail()).containsIgnoringCase("cancel");
            assertThat(remote.calls("CancelTask")).hasSize(1);
            assertThat(remote.calls("CancelTask").get(0).path("params").path("id").asText()).isEqualTo("t-1");
        }
    }

    @Test
    void past_the_deadline_the_remote_task_is_cancelled_and_the_engine_gets_a_timeout() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "working")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            ErrorInfo error = failure(handler.execute(ctx(Instant.now().plusMillis(300), Sensitivity.INTERNAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_TIMEOUT);
            assertThat(remote.calls("CancelTask")).hasSize(1);
        }
    }

    /** RF9 */
    @Test
    void the_answer_is_audited_with_the_actor_the_cause_and_no_content() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.completed("t-1", "{\"verdict\":\"ok\"}")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture().join();

            AuditLog.AuditRecord record = audit.get(0);
            assertThat(record.kind()).isEqualTo("resident");
            assertThat(record.outcome()).isEqualTo("answered");
            assertThat(record.instanceId()).isEqualTo("i-1");
            assertThat(record.detail()).containsEntry("actor", "ops-claw").containsEntry("causation", "cause-7")
                    .containsEntry("task", "t-1").containsEntry("skill", "triage-conflict");
            assertThat(record.toString()).doesNotContain("SECRET-CONFLICT");
        }
    }

    /** SDD S.19, CA2: a review task nobody answers expires, is cancelled remotely, and is not sent again. */
    @Test
    void a_review_nobody_answers_expires_and_the_task_is_not_sent_twice() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer((method, params) -> method.equals("CancelTask") ? FakeA2a.task("t-1", "canceled")
                    : FakeA2a.inputRequired("t-1", "{\"question\":\"approve the plan?\"}"));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    question -> new CompletableFuture<>(), log);

            ErrorInfo error = failure(handler.execute(ctx(Instant.now().plusMillis(300), Sensitivity.INTERNAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_TIMEOUT);
            assertThat(remote.calls("SendMessage")).hasSize(1);
            assertThat(remote.calls("CancelTask")).hasSize(1);
        }
    }

    /** SDD S.19, CA2: a review that fell into NEEDS_REVIEW (the remote says failed) is an error, never a rerun. */
    @Test
    void a_review_that_failed_remotely_is_not_run_again() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.task("t-1", "failed")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    q -> CompletableFuture.completedFuture(Json.obj()), log);

            ErrorInfo error = failure(handler.execute(ctx(null, Sensitivity.INTERNAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_RUNTIME);
            assertThat(remote.calls("SendMessage")).hasSize(1);
        }
    }

    /** S.19, RF2: the human decides on the remote side (Telegram), so Stint only waits and never answers for them. */
    @Test
    void a_review_the_remote_decides_is_waited_for_and_never_answered() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.inputRequired("t-1", "{\"approve\":\"plan\"}"), FakeA2a.inputRequired("t-1", "{}"),
                    FakeA2a.completed("t-1", "{\"verdict\":\"approved\"}")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    InputProvider.REMOTE, log);

            JsonNode result = handler.execute(ctx(null, Sensitivity.INTERNAL)).toCompletableFuture().join();

            assertThat(result.path("verdict").asText()).isEqualTo("approved");
            assertThat(remote.calls("SendMessage")).hasSize(1);
        }
    }

    @Test
    void a_review_the_remote_never_decides_ends_at_the_deadline_and_cancels_the_task() throws Exception {
        try (FakeA2a remote = new FakeA2a()) {
            remote.answer(script(FakeA2a.inputRequired("t-1", "{}")));
            ResidentHandler handler = new ResidentHandler(spec(remote, Duration.ofMillis(20), false), new A2aClient(), null,
                    InputProvider.REMOTE, log);

            ErrorInfo error = failure(handler.execute(ctx(Instant.now().plusMillis(300), Sensitivity.INTERNAL)));

            assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_TIMEOUT);
            assertThat(remote.calls("CancelTask")).hasSize(1);
        }
    }
}
