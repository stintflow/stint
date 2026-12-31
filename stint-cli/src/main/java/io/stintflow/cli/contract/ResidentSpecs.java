package io.stintflow.cli.contract;

import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;

import io.stintflow.a2a.PushTarget;
import io.stintflow.a2a.ResidentSpec;
import io.stintflow.spi.Sensitivity;

/**
 * SDD 4.8: builds the {@link ResidentSpec} of each resident a contract declares, so the handler is wired from the contract and
 * not by hand. The contract says who, which card, which skill, what comes back and how high the data may go; it never holds a
 * token. The token of each peer comes from {@code tokens} (an environment variable or a vault, chosen by the host), and a
 * resident for which there is none is refused rather than called without one.
 */
public final class ResidentSpecs {

    /** How often {@code GetTask} runs when no push arrives. */
    public static final Duration POLL_EVERY = Duration.ofSeconds(2);

    private ResidentSpecs() {
    }

    /**
     * @param contract the loaded contract
     * @param tokens   the bearer for a peer id, or {@code null} when there is none
     * @param push     where the pushes go for a peer id, or {@code null} to poll only
     * @throws IllegalStateException when a resident has no token, or its produced fact has no schema
     */
    public static Map<String, ResidentSpec> from(Contract contract, Function<String, String> tokens,
            Function<String, PushTarget> push) {
        Map<String, ResidentSpec> specs = new LinkedHashMap<>();
        contract.residents().forEach((id, resident) -> {
            String token = tokens.apply(id);
            if (token == null || token.isBlank()) {
                throw new IllegalStateException("resident " + id + " has no token: the contract holds none, "
                        + "so the host must supply the one of this peer");
            }
            Contract.Fact produced = contract.publishes().get(resident.produces());
            if (produced == null || produced.schema() == null) {
                throw new IllegalStateException("resident " + id + " produces " + resident.produces()
                        + ", which the contract does not publish with a schema");
            }
            Sensitivity ceiling = resident.ceiling() == null ? Sensitivity.INTERNAL : resident.ceiling();
            specs.put(id, new ResidentSpec(id, URI.create(resident.card()), resident.skill(), produced.schema(), ceiling,
                    POLL_EVERY, push == null ? null : push.apply(id), token));
        });
        return specs;
    }
}
