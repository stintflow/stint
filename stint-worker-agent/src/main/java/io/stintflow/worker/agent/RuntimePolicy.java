package io.stintflow.worker.agent;

import java.util.List;
import java.util.Optional;

import io.stintflow.spi.Sensitivity;

/** The port of SDD 4.7, RF6: which runtime and which model may handle data of a level. Empty means none: the run is refused. */
public interface RuntimePolicy {

    /** @param preferred the contract's {@code harness.runtimes}, most preferred first */
    Optional<Choice> choose(Sensitivity level, List<String> preferred);

    record Choice(String runtime, String model) {
    }
}
