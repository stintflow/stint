package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.a2a.ResidentSpec;
import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ResidentSpecs;
import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;

/** SDD 4.12: the contract of the contract-authoring plugin, its draft check and the wiring of its resident from the contract. */
class ContractAuthorTest {

    private static final Path DIR = Path.of("..", "contracts", "contract-author");
    private static final Path CONTRACT = DIR.resolve("contract.yaml");

    @Test
    void draft_check_prints_the_data_of_the_drafted_fact_and_succeeds_for_the_plugin_contract() {
        CliTest.Run run = stint("contract", "draft-check", "--request-id", "r-1", "--json", "--external",
                "io.stintflow.contracts.contract-drafted.v1", CONTRACT.toString(), DIR.toString());

        JsonNode out = Json.read(run.out().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThat(out.path("requestId").asText()).isEqualTo("r-1");
        assertThat(out.path("contentHash").asText()).isNotBlank();
        assertThat(out.path("verify").path("errors").asInt()).isZero();
        assertThat(out.path("lint").path("errors").asInt()).isZero();
        assertThat(out.path("ok").asBoolean()).isTrue();
        assertThat(run.exit()).isZero();
    }

    @Test
    void draft_check_never_passes_a_contract_that_does_not_load() {
        CliTest.Run run = stint("contract", "draft-check", "--json", DIR.resolve("contract-requested.json").toString(),
                DIR.toString());

        JsonNode out = Json.read(run.out().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThat(out.path("ok").asBoolean()).isFalse();
        assertThat(run.exit()).isEqualTo(1);
    }

    @Test
    void the_resident_is_wired_from_the_contract_with_a_token_the_host_supplies() {
        Contract contract = Contract.load(CONTRACT);

        Map<String, ResidentSpec> specs = ResidentSpecs.from(contract, id -> "tok-" + id, null);

        ResidentSpec author = specs.get("contract-author");
        assertThat(author.skill()).isEqualTo("draft-contract");
        assertThat(author.ceiling()).isEqualTo(Sensitivity.INTERNAL);
        assertThat(author.schema().path("required").toString()).contains("contractRef");
        assertThat(author.bearer()).isEqualTo("tok-contract-author");
    }

    @Test
    void a_resident_without_a_token_is_refused_not_called_without_one() {
        Contract contract = Contract.load(CONTRACT);

        assertThatThrownBy(() -> ResidentSpecs.from(contract, id -> null, null))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("contract-author has no token");
    }
}
