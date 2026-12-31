package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.8, RF10: the egress rule a resident inside OpenShell needs — the BlobStore and the Stint route, nothing else. */
class OpenShellExportTest {

    @TempDir
    Path dir;

    private Path contract(String residents) throws IOException {
        Files.writeString(dir.resolve("triage.json"), "{\"type\":\"object\"}");
        return Files.writeString(dir.resolve("c.yaml"), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.conflict-triaged.v1
                    schema: triage.json
                    producedBy: [ops-claw]
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                %s
                """.formatted(residents.indent(2).stripTrailing()));
    }

    private static final String RESIDENT = """
            - id: ops-claw
              kind: resident
              protocol: a2a
              card: https://claw.internal/.well-known/agent-card.json
              skill: triage-conflict
              consumes: io.stintflow.reports.report-sent.v1
              produces: {type: io.stintflow.reports.conflict-triaged.v1, schema: triage.json}
              activation: resident
              ceiling: internal
            """;

    @Test
    void the_policy_denies_by_default_and_allows_only_the_blobstore_and_the_stint_route_for_each_resident() throws IOException {
        CliTest.Run run = stint("export", "openshell-policy", contract(RESIDENT).toString(), "--json",
                "--blobstore", "blobs.internal:443", "--stint", "stint.internal:8443");

        assertThat(run.exit()).as(run.err()).isZero();
        var policy = run.json();
        assertThat(policy.path("defaultEgress").asText()).isEqualTo("deny");
        var rule = policy.path("residents").path("ops-claw").path("egress");
        assertThat(rule).extracting(n -> n.path("host").asText()).containsExactlyInAnyOrder("blobs.internal:443",
                "stint.internal:8443");
    }

    @Test
    void a_contract_with_no_resident_exports_an_empty_policy_and_a_missing_destination_is_a_usage_error() throws IOException {
        Path none = contract("- {id: w, kind: workflow}");

        assertThat(stint("export", "openshell-policy", none.toString(), "--json", "--blobstore", "b:1", "--stint", "s:1")
                .json().path("residents")).isEmpty();
        assertThat(stint("export", "openshell-policy", none.toString()).exit()).isEqualTo(2);
    }
}
