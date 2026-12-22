package io.stintflow.worker.agentlocal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

/** SDD 4.9, RF7, CA7: a model server comes up only when a participant asks, within a RAM budget, one big model at a time; the peak is recorded per stage. */
class ModelServersTest {

    final List<String> events = new ArrayList<>();
    boolean ready = true;

    private final ServerStarter starter = spec -> {
        events.add("start " + spec.id());
        return new ServerStarter.Running() {
            @Override
            public boolean ready() {
                return ready;
            }

            @Override
            public void stop() {
                events.add("stop " + spec.id());
            }
        };
    };

    private static ModelServerSpec spec(String id, long mb) {
        return new ModelServerSpec(id, List.of("llama-server", "-m", id), URI.create("http://127.0.0.1:8080/" + id), mb);
    }

    private ModelServers servers(long ramMb) {
        return new ModelServers(List.of(spec("big", 20_000), spec("bigger", 22_000), spec("small", 1_100), spec("mid", 4_000)),
                ramMb, starter, Duration.ofMillis(300));
    }

    @Test
    void nothing_is_started_until_a_participant_asks() {
        ModelServers servers = servers(32_000);

        assertThat(servers.running()).isEmpty();
        assertThat(events).isEmpty();
    }

    @Test
    void a_model_is_started_once_and_reused() {
        ModelServers servers = servers(32_000);

        try (ModelServers.Lease first = servers.acquire("small", "dev")) {
            try (ModelServers.Lease second = servers.acquire("small", "dev")) {
                assertThat(second.endpoint()).isEqualTo(first.endpoint());
            }
        }

        assertThat(events).containsExactly("start small");
    }

    @Test
    void small_models_live_together_when_the_ram_fits() {
        ModelServers servers = servers(32_000);

        try (var a = servers.acquire("small", "helper"); var b = servers.acquire("mid", "dev")) {
            assertThat(servers.running()).containsExactlyInAnyOrder("small", "mid");
        }
    }

    /** CA7: one big model at a time — an idle one is stopped to make room. */
    @Test
    void an_idle_model_is_stopped_to_fit_a_big_one() {
        ModelServers servers = servers(32_000);

        servers.acquire("big", "dev").close();
        try (var lease = servers.acquire("bigger", "dev")) {
            assertThat(servers.running()).containsExactly("bigger");
        }

        assertThat(events).containsExactly("start big", "stop big", "start bigger");
    }

    @Test
    void a_model_in_use_is_never_stopped_for_another_so_the_request_is_refused() {
        ModelServers servers = servers(32_000);

        try (var held = servers.acquire("big", "dev")) {
            assertThatThrownBy(() -> servers.acquire("bigger", "consultant")).isInstanceOf(ModelServerBusy.class)
                    .hasMessageContaining("bigger");
            assertThat(servers.running()).containsExactly("big");
        }
    }

    @Test
    void the_peak_of_memory_is_recorded_per_stage() {
        ModelServers servers = servers(32_000);

        try (var a = servers.acquire("small", "explore"); var b = servers.acquire("mid", "explore")) {
            // two models up in the stage "explore"
        }
        servers.acquire("big", "implement").close();

        assertThat(servers.peaks()).containsEntry("explore", 5_100L).containsEntry("implement", 20_000L + 1_100L + 4_000L);
    }

    @Test
    void a_server_that_does_not_become_ready_is_stopped_and_reported() {
        ModelServers servers = servers(32_000);
        ready = false;

        assertThatThrownBy(() -> servers.acquire("small", "dev")).isInstanceOf(ModelServerFailed.class)
                .hasMessageContaining("small");

        assertThat(events).containsExactly("start small", "stop small");
        assertThat(servers.running()).isEmpty();
    }

    @Test
    void an_unknown_model_is_refused() {
        assertThatThrownBy(() -> servers(32_000).acquire("ghost", "dev")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ghost");
    }

    @Test
    void closing_stops_everything() {
        ModelServers servers = servers(32_000);
        servers.acquire("small", "dev").close();
        servers.acquire("mid", "dev").close();

        servers.close();

        assertThat(servers.running()).isEmpty();
        assertThat(events).contains("stop small", "stop mid");
    }
}
