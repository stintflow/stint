package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD S.19, RF3, CA4: a human point is declared with a timeout and a way out, or verify refuses it. */
class HumanPointsContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    @TempDir
    Path dir;

    private Path contract(String name, String points) throws IOException {
        return Files.writeString(dir.resolve(name), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - id: 'reports:send-report'
                    kind: workflow
                    humanPoints:
                %s
                  - {id: 'archive:archive-report', kind: workflow}
                """.formatted(points.indent(6).stripTrailing()));
    }

    private static final String GOOD = """
            - {id: plan, on: plan, timeout: PT30M, onTimeout: deny}
            - {id: delivery, on: delivery, timeout: PT1H, onTimeout: abort}
            """;

    private static List<String> rules(Path file) {
        return stint("contract", "verify", "--json", file.toString(), SEND, ARCHIVE).json().get("diagnostics")
                .findValuesAsText("rule");
    }

    @Test
    void points_with_a_timeout_and_a_way_out_are_clean_and_part_of_the_hash() throws IOException {
        Path file = contract("c.yaml", GOOD);

        assertThat(rules(file)).doesNotContain("human-point-without-timeout", "human-point-without-exit", "invalid-contract");
        assertThat(stint("contract", "hash", file.toString()).out())
                .isNotEqualTo(stint("contract", "hash", contract("o.yaml", GOOD.replace("PT30M", "PT45M")).toString()).out());
    }

    /** CA4 */
    @Test
    void a_point_without_a_timeout_or_without_a_way_out_is_refused() throws IOException {
        assertThat(rules(contract("a.yaml", "- {id: plan, on: plan, onTimeout: deny}"))).contains("human-point-without-timeout");
        assertThat(rules(contract("b.yaml", "- {id: plan, on: plan, timeout: PT30M}"))).contains("human-point-without-exit");
        assertThat(stint("contract", "verify", contract("c.yaml", "- {id: plan, on: plan, onTimeout: deny}").toString(), SEND, ARCHIVE)
                .exit()).isEqualTo(1);
    }

    @Test
    void a_malformed_point_fails_closed() throws IOException {
        for (String bad : List.of("- {id: plan, on: coffee, timeout: PT1M, onTimeout: deny}",
                "- {id: plan, on: plan, timeout: soon, onTimeout: deny}",
                "- {id: plan, on: plan, timeout: PT1M, onTimeout: ignore}",
                "- {id: plan, on: plan, timeout: PT0S, onTimeout: deny}",
                "- {on: plan, timeout: PT1M, onTimeout: deny}",
                "- {id: plan, on: plan, timeout: PT1M, onTimeout: deny, mood: bad}")) {
            assertThat(stint("contract", "verify", contract("bad.yaml", bad).toString(), SEND, ARCHIVE).exit()).as(bad)
                    .isEqualTo(1);
        }
    }

    @Test
    void diff_asks_for_review_when_a_point_goes_away_or_waits_longer() throws IOException {
        Path before = contract("before.yaml", GOOD);
        Path removed = contract("removed.yaml", "- {id: plan, on: plan, timeout: PT30M, onTimeout: deny}");
        Path longer = contract("longer.yaml", GOOD.replace("PT30M", "PT3H"));
        Path shorter = contract("shorter.yaml", GOOD.replace("PT30M", "PT10M"));

        for (Path changed : List.of(removed, longer)) {
            assertThat(stint("contract", "diff", "--json", before.toString(), changed.toString()).json().get("changes"))
                    .as(changed.getFileName().toString()).extracting(c -> c.get("kind").asText()).contains("review");
        }
        assertThat(stint("contract", "diff", "--json", before.toString(), shorter.toString()).json().get("changes")
                .findValuesAsText("kind")).doesNotContain("review");
    }
}
