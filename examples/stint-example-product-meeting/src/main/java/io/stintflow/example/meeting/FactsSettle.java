package io.stintflow.example.meeting;

import java.time.Duration;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;

/**
 * An instance is saved as ended a moment before the facts it emitted reach the channel, so whoever reads the channel right after
 * the instance ended can miss one. This waits until the number of facts stops changing for {@code quiet}, at most {@code limit}:
 * a bound on that moment, not a guarantee, so a caller that needs one particular fact still waits for that fact.
 */
final class FactsSettle {

    private FactsSettle() {
    }

    static void await(IntSupplier count, Duration quiet, Duration limit) {
        long end = System.nanoTime() + limit.toNanos();
        int seen = count.getAsInt();
        long stableSince = System.nanoTime();
        while (System.nanoTime() < end) {
            LockSupport.parkNanos(Duration.ofMillis(5).toNanos());
            int now = count.getAsInt();
            if (now != seen) {
                seen = now;
                stableSince = System.nanoTime();
            } else if (System.nanoTime() - stableSince >= quiet.toNanos()) {
                return;
            }
        }
    }
}
