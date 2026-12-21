package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

/** SDD 4.4, RF3, RF4 and CA2: a chain runs in memory and is shown by its chain id. */
class SimulateTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";
    private static final String SIM = "src/test/resources/simulate/";

    private static CliTest.Run simulate(String... extra) {
        List<String> args = new ArrayList<>(List.of("simulate", "--json", "--fixtures", SIM + "fixtures.json"));
        args.addAll(List.of(extra));
        args.addAll(List.of(SEND, ARCHIVE));
        return stint(args.toArray(String[]::new));
    }

    private static List<String> steps(JsonNode timeline) {
        List<String> steps = new ArrayList<>();
        timeline.get("steps").forEach(s -> steps.add(s.get("kind").asText() + " " + s.get("name").asText()));
        return steps;
    }

    /** CA2 */
    @Test
    void send_report_then_archive_report_run_on_one_chain() {
        CliTest.Run run = simulate("--start", "reports:send-report", "--input", SIM + "report-input.json");

        JsonNode timeline = run.json();
        assertThat(run.exit()).as(run.out() + run.err()).isZero();
        assertThat(steps(timeline)).containsSubsequence(
                "instance reports:send-report",
                "task send-email",
                "fact io.stintflow.reports.report-sent.v1",
                "instance archive:archive-report",
                "task archive-record");
        assertThat(timeline.get("chains")).hasSize(1);
        String chain = timeline.get("chains").get(0).asText();
        timeline.get("steps").forEach(step -> assertThat(step.get("chainId").asText()).isEqualTo(chain));
        assertThat(timeline.get("instances")).extracting(i -> i.get("status").asText())
                .containsOnly("COMPLETED");
    }

    /** RF3: only the participants the chain reaches run; the others never start. */
    @Test
    void an_event_starts_only_the_definitions_that_listen_to_it() {
        CliTest.Run run = simulate("--event", SIM + "report-sent.json");

        assertThat(run.exit()).as(run.out() + run.err()).isZero();
        assertThat(steps(run.json())).contains("instance archive:archive-report")
                .doesNotContain("instance reports:send-report");
    }

    /** RF4 */
    @Test
    void the_fixture_gives_each_task_its_output() {
        CliTest.Run run = simulate("--start", "reports:send-report", "--input", SIM + "report-input.json");

        JsonNode send = null;
        for (JsonNode step : run.json().get("steps")) {
            if (step.get("name").asText().equals("send-email")) {
                send = step;
            }
        }
        assertThat(send).isNotNull();
        assertThat(send.at("/output/messageId").asText()).isEqualTo("msg-1");
        assertThat(send.at("/input/to").asText()).isEqualTo("ops@example.com");
    }

    @Test
    void a_failing_fixture_fails_the_run_and_shows_where() {
        CliTest.Run run = stint("simulate", "--json", "--fixtures", SIM + "failing.json", "--start",
                "reports:send-report", "--input", SIM + "report-input.json", SEND, ARCHIVE);

        assertThat(run.exit()).isEqualTo(1);
        assertThat(run.json().get("instances")).extracting(i -> i.get("status").asText()).contains("FAILED");
    }

    @Test
    void a_task_without_a_fixture_is_reported_by_name() {
        CliTest.Run run = stint("simulate", "--json", "--start", "reports:send-report", "--input",
                SIM + "report-input.json", SEND, ARCHIVE);

        assertThat(run.exit()).isEqualTo(1);
        assertThat(run.json().get("missingFixtures")).extracting(JsonNode::asText).containsExactly("send-email");
    }

    @Test
    void something_to_start_is_required() {
        assertThat(stint("simulate", "--fixtures", SIM + "fixtures.json", SEND).exit()).isEqualTo(2);
    }
}
