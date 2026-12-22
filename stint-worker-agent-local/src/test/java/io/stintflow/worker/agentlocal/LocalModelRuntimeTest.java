package io.stintflow.worker.agentlocal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.FinishReason;
import dev.langchain4j.model.output.TokenUsage;
import io.stintflow.wire.Json;
import io.stintflow.worker.agent.AgentInvocation;
import io.stintflow.worker.agent.AgentOutput;
import io.stintflow.worker.agent.AgentRuntimeException;

/** SDD 4.9, RF6 (option B): the harness's own loop over LangChain4j; the tools of the contract are executed by the harness, inside its limits. */
class LocalModelRuntimeTest {

    @TempDir
    Path dir;

    /** A model that answers by a rule and remembers every request; nothing goes over the network. */
    static final class Scripted implements ChatModel {
        final List<ChatRequest> requests = new ArrayList<>();
        private final Function<ChatRequest, AiMessage> rule;

        Scripted(Function<ChatRequest, AiMessage> rule) {
            this.rule = rule;
        }

        @Override
        public ChatResponse doChat(ChatRequest request) {
            requests.add(request);
            return ChatResponse.builder().aiMessage(rule.apply(request)).modelName("scripted")
                    .tokenUsage(new TokenUsage(10, 5)).finishReason(FinishReason.STOP).build();
        }

        List<String> toolNames(int request) {
            return requests.get(request).toolSpecifications().stream().map(t -> t.name()).toList();
        }
    }

    private static AiMessage call(String name, String arguments) {
        return AiMessage.from(ToolExecutionRequest.builder().id("t" + System.nanoTime()).name(name).arguments(arguments).build());
    }

    private static String lastToolResult(ChatRequest request) {
        for (ChatMessage message : request.messages().reversed()) {
            if (message instanceof ToolExecutionResultMessage result) {
                return result.text();
            }
        }
        return "";
    }

    private AgentInvocation invocation(List<String> tools) throws IOException {
        Path work = Files.createDirectories(dir.resolve("work"));
        Path input = Files.createDirectories(dir.resolve("input"));
        Files.writeString(input.resolve("payload.json"), "{\"meeting\":\"PAYLOAD-TEXT\"}");
        Files.writeString(input.resolve("schema.json"), "{}");
        Files.writeString(dir.resolve("secret.txt"), "OUTSIDE");
        Files.writeString(work.resolve("README.md"), "readme");
        return new AgentInvocation("t", work, input.resolve("payload.json"), input.resolve("schema.json"),
                Json.read("{\"type\":\"object\"}".getBytes(StandardCharsets.UTF_8)), "Draft the ADR.", tools, "local-model",
                Duration.ofMinutes(1));
    }

    private LocalModelRuntime runtime(Scripted model) {
        return new LocalModelRuntime(model, 6);
    }

    @Test
    void a_final_json_answer_is_the_output_with_the_tokens_of_the_loop() throws IOException {
        Scripted model = new Scripted(r -> AiMessage.from("{\"title\":\"Use SQS\"}"));

        AgentOutput out = runtime(model).run(invocation(List.of("read")));

        assertThat(out.output().path("title").asText()).isEqualTo("Use SQS");
        assertThat(out.inputTokens()).isEqualTo(10);
        assertThat(out.outputTokens()).isEqualTo(5);
        assertThat(runtime(model).name()).isEqualTo("openai-compatible");
    }

    /** RF5 of 4.7: the payload is a file the model reads through a tool; the first message carries the path, not the content. */
    @Test
    void the_model_reads_the_payload_through_a_tool_and_not_from_the_prompt() throws IOException {
        Scripted model = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{\"title\":\"x\"}")
                : call("read_file", "{\"path\":\"" + dir.resolve("input/payload.json").toString().replace("\\", "\\\\") + "\"}"));

        runtime(model).run(invocation(List.of("read")));

        assertThat(model.requests.get(0).messages().toString()).doesNotContain("PAYLOAD-TEXT");
        assertThat(lastToolResult(model.requests.get(1))).contains("PAYLOAD-TEXT");
    }

    /** RF2 of 4.7 at the loop: the model is offered the tools the contract gave, no others. */
    @Test
    void only_the_declared_tools_are_offered() throws IOException {
        Scripted readOnly = new Scripted(r -> AiMessage.from("{}"));
        Scripted all = new Scripted(r -> AiMessage.from("{}"));

        runtime(readOnly).run(invocation(List.of("read")));
        runtime(all).run(invocation(List.of("read", "write(docs/**)", "shell(java)")));

        assertThat(readOnly.toolNames(0)).containsExactlyInAnyOrder("read_file", "list_files");
        assertThat(all.toolNames(0)).containsExactlyInAnyOrder("read_file", "list_files", "write_file", "run_command");
    }

    @Test
    void a_read_outside_the_workspace_and_the_input_is_refused_to_the_model_not_performed() throws IOException {
        Scripted model = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{}")
                : call("read_file", "{\"path\":\"../secret.txt\"}"));

        runtime(model).run(invocation(List.of("read")));

        assertThat(lastToolResult(model.requests.get(1))).doesNotContain("OUTSIDE").containsIgnoringCase("not allowed");
    }

    @Test
    void a_write_goes_only_where_the_glob_allows() throws IOException {
        Scripted inside = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{}") : call("write_file", "{\"path\":\"docs/adr/1.md\",\"content\":\"decision\"}"));
        Scripted outside = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{}") : call("write_file", "{\"path\":\"src/Evil.java\",\"content\":\"x\"}"));
        AgentInvocation invocation = invocation(List.of("read", "write(docs/**)"));

        runtime(inside).run(invocation);
        runtime(outside).run(invocation);

        assertThat(Files.readString(invocation.workdir().resolve("docs/adr/1.md"))).isEqualTo("decision");
        assertThat(invocation.workdir().resolve("src/Evil.java")).doesNotExist();
        assertThat(lastToolResult(outside.requests.get(1))).containsIgnoringCase("not allowed");
    }

    @Test
    void a_command_runs_only_when_it_starts_with_the_declared_prefix() throws IOException {
        Scripted allowed = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{}") : call("run_command", "{\"command\":\"java -version\"}"));
        Scripted refused = new Scripted(r -> r.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage)
                ? AiMessage.from("{}") : call("run_command", "{\"command\":\"javac -version\"}"));
        AgentInvocation invocation = invocation(List.of("read", "shell(java -version)"));

        runtime(allowed).run(invocation);
        runtime(refused).run(invocation);

        assertThat(lastToolResult(allowed.requests.get(1))).containsIgnoringCase("version");
        assertThat(lastToolResult(refused.requests.get(1))).containsIgnoringCase("not allowed");
    }

    @Test
    void a_model_that_never_answers_is_cut_by_the_step_limit() throws IOException {
        Scripted model = new Scripted(r -> call("list_files", "{\"path\":\".\"}"));

        assertThatThrownBy(() -> runtime(model).run(invocation(List.of("read")))).isInstanceOf(AgentRuntimeException.class)
                .satisfies(e -> assertThat(((AgentRuntimeException) e).reason()).isEqualTo(AgentRuntimeException.Reason.EXIT));
        assertThat(model.requests).hasSize(6);
    }

    @Test
    void the_time_of_the_invocation_is_respected_between_steps() throws IOException {
        Scripted model = new Scripted(r -> call("list_files", "{\"path\":\".\"}"));
        AgentInvocation base = invocation(List.of("read"));
        AgentInvocation expired = new AgentInvocation(base.task(), base.workdir(), base.inputFile(), base.schemaFile(),
                base.schema(), base.instruction(), base.tools(), base.model(), Duration.ZERO);

        assertThatThrownBy(() -> runtime(model).run(expired)).isInstanceOf(AgentRuntimeException.class)
                .satisfies(e -> assertThat(((AgentRuntimeException) e).reason()).isEqualTo(AgentRuntimeException.Reason.TIMEOUT));
    }

    @Test
    void a_tool_this_runtime_cannot_serve_is_refused_before_the_model_is_called() throws IOException {
        Scripted model = new Scripted(r -> AiMessage.from("{}"));

        assertThatThrownBy(() -> runtime(model).run(invocation(List.of("read", "url(https://x.org/**)"))))
                .isInstanceOf(AgentRuntimeException.class)
                .satisfies(e -> assertThat(((AgentRuntimeException) e).reason())
                        .isEqualTo(AgentRuntimeException.Reason.UNSUPPORTED));
        assertThat(model.requests).isEmpty();
    }

    @Test
    void a_final_text_that_is_not_json_is_unreadable_and_not_quoted() throws IOException {
        Scripted model = new Scripted(r -> AiMessage.from("SECRET prose, not json"));

        assertThatThrownBy(() -> runtime(model).run(invocation(List.of("read")))).isInstanceOf(AgentRuntimeException.class)
                .satisfies(e -> {
                    assertThat(((AgentRuntimeException) e).reason()).isEqualTo(AgentRuntimeException.Reason.UNREADABLE);
                    assertThat(e.getMessage()).doesNotContain("SECRET");
                });
    }

    @Test
    void the_runtime_declares_that_it_scopes_tools_and_writes_itself_but_not_the_schema() {
        var capabilities = runtime(new Scripted(r -> AiMessage.from("{}"))).capabilities();

        assertThat(capabilities.toolFilter()).isTrue();
        assertThat(capabilities.writeScope()).isTrue();
        assertThat(capabilities.outputSchema()).isFalse();
    }

    @SuppressWarnings("unused")
    private static JsonNode unused() {
        return null;
    }
}
