package io.stintflow.a2a;

import java.net.URI;
import java.time.Duration;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.Sensitivity;

/**
 * A participant {@code kind: resident, protocol: a2a} (SDD 4.8, RF1).
 *
 * @param card      the URL of its Agent Card
 * @param schema    the schema of the fact it produces: the artifact is validated against it
 * @param ceiling   the highest level of data it may receive
 * @param pollEvery how often {@code GetTask} runs when no push arrives
 * @param push      where it pushes, or {@code null} to be polled only
 * @param bearer    the token of this contract and peer — never the token of the agent's own gateway (RF11)
 */
public record ResidentSpec(String id, URI card, String skill, JsonNode schema, Sensitivity ceiling, Duration pollEvery,
        PushTarget push, String bearer) {
}
