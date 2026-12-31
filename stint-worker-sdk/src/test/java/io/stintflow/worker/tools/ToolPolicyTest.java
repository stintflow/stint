package io.stintflow.worker.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.stintflow.spi.Sensitivity;

/** SDD 4.5, RF1 and RF5: the vocabulary of inline tools and the policy that restricts it by level. */
class ToolPolicyTest {

    @Test
    void the_vocabulary_is_read_write_shell_url_and_mcp() {
        assertThat(ToolSpec.parse("read")).isEqualTo(new ToolSpec(ToolSpec.Kind.READ, null));
        assertThat(ToolSpec.parse("write(docs/adr/**)")).isEqualTo(new ToolSpec(ToolSpec.Kind.WRITE, "docs/adr/**"));
        assertThat(ToolSpec.parse("shell(mvn test)")).isEqualTo(new ToolSpec(ToolSpec.Kind.SHELL, "mvn test"));
        assertThat(ToolSpec.parse("url(https://example.com/*)").kind()).isEqualTo(ToolSpec.Kind.URL);
        assertThat(ToolSpec.mcp("knowledge-recall")).isEqualTo(new ToolSpec(ToolSpec.Kind.MCP, "knowledge-recall"));
        assertThatThrownBy(() -> ToolSpec.parse("teleport")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("teleport");
        assertThatThrownBy(() -> ToolSpec.parse("write")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("write");
    }

    /** CA3: the policy denies an inline tool for the restricted level. */
    @Test
    void restricted_data_allows_only_read_and_write() {
        ToolPolicy policy = ToolPolicy.standard();

        assertThat(policy.refusal(ToolSpec.parse("read"), Sensitivity.RESTRICTED)).isEmpty();
        assertThat(policy.refusal(ToolSpec.parse("write(docs/**)"), Sensitivity.RESTRICTED)).isEmpty();
        assertThat(policy.refusal(ToolSpec.parse("shell(mvn)"), Sensitivity.RESTRICTED)).hasValueSatisfying(
                reason -> assertThat(reason).contains("shell(mvn)", "restricted"));
        assertThat(policy.refusal(ToolSpec.parse("url(*)"), Sensitivity.RESTRICTED)).isPresent();
        assertThat(policy.refusal(ToolSpec.mcp("knowledge-recall"), Sensitivity.RESTRICTED)).isPresent();
    }

    @Test
    void a_missing_level_is_the_restricted_one() {
        assertThat(ToolPolicy.standard().refusal(ToolSpec.parse("shell(mvn)"), null)).isPresent();
    }

    @Test
    void confidential_data_denies_the_network_and_internal_allows_everything() {
        ToolPolicy policy = ToolPolicy.standard();

        assertThat(policy.refusal(ToolSpec.parse("shell(mvn)"), Sensitivity.CONFIDENTIAL)).isEmpty();
        assertThat(policy.refusal(ToolSpec.mcp("knowledge-recall"), Sensitivity.CONFIDENTIAL)).isEmpty();
        assertThat(policy.refusal(ToolSpec.parse("url(*)"), Sensitivity.CONFIDENTIAL)).isPresent();
        assertThat(policy.refusal(ToolSpec.parse("url(*)"), Sensitivity.INTERNAL)).isEmpty();
    }

    @Test
    void a_list_is_checked_as_a_whole_and_every_refusal_is_returned() {
        List<String> refusals = ToolPolicy.standard().refusals(
                List.of("read", "shell(mvn)", "url(*)"), Sensitivity.RESTRICTED);

        assertThat(refusals).hasSize(2);
    }
}
