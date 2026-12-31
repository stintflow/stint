package io.stintflow.worker.agentlocal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;
import io.stintflow.worker.agent.AgentInvocation;
import io.stintflow.worker.agent.AgentOutput;
import io.stintflow.worker.agent.AgentRuntime;
import io.stintflow.worker.agent.Capabilities;
import io.stintflow.worker.agent.LevelRuntimePolicy;
import io.stintflow.worker.agent.SubagentBroker;
import io.stintflow.worker.agent.SubagentMcp;
import io.stintflow.worker.agent.SubagentSpec;

/** SDD 4.9, RF2 in the local loop: the subagents of the invocation are tools of the model, served by the harness. */
class SubagentToolsTest {

    @TempDir
    Path dir;

    @Test
    void the_model_calls_a_subagent_as_a_tool_and_gets_its_answer() throws Exception {
        JsonNode note = Json.read("{\"type\":\"object\"}".getBytes(StandardCharsets.UTF_8));
        AgentRuntime helperRuntime = new AgentRuntime() {
            public String name() {
                return "openai-compatible";
            }

            public Capabilities capabilities() {
                return new Capabilities(false, true, true, false);
            }

            public AgentOutput run(AgentInvocation i) {
                return new AgentOutput(Json.read("{\"note\":\"from helper\"}".getBytes(StandardCharsets.UTF_8)), "t", 1, 1);
            }
        };
        SubagentBroker broker = new SubagentBroker("dev",
                List.of(new SubagentSpec("helper", "mechanical", "openai-compatible", "m", List.of("read"), 400, 2, note,
                        Sensitivity.INTERNAL)), List.of("read"), List.of(helperRuntime),
                LevelRuntimePolicy.of(Map.of(Sensitivity.INTERNAL, Map.of("openai-compatible", "m"))), Sensitivity.INTERNAL,
                dir, Duration.ofMinutes(1), r -> { }, "chain");
        Path work = Files.createDirectories(dir.resolve("work"));
        Path input = Files.createDirectories(dir.resolve("input"));
        Files.writeString(input.resolve("payload.json"), "{}");
        List<ChatRequest> requests = new ArrayList<>();
        ChatModel model = new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                requests.add(request);
                boolean answered = request.messages().stream().anyMatch(m -> m instanceof ToolExecutionResultMessage);
                return ChatResponse.builder().aiMessage(answered ? AiMessage.from("{\"title\":\"done\"}")
                        : AiMessage.from(ToolExecutionRequest.builder().id("1").name("subagent_helper")
                                .arguments("{\"input\":\"{\\\"q\\\":1}\"}").build())).build();
            }
        };
        AgentInvocation invocation = new AgentInvocation("dev", work, input.resolve("payload.json"),
                input.resolve("schema.json"), Json.obj(), "Do it.", List.of("read"), "m", Duration.ofMinutes(1),
                new SubagentMcp(broker));

        new LocalModelRuntime(model, 5).run(invocation);

        assertThat(requests.get(0).toolSpecifications().stream().map(t -> t.name()).toList()).contains("subagent_helper");
        String result = "";
        for (ChatMessage m : requests.get(1).messages()) {
            if (m instanceof ToolExecutionResultMessage r) {
                result = r.text();
            }
        }
        assertThat(result).contains("from helper");
        assertThat(broker.calls("helper")).isEqualTo(1);
    }
}
