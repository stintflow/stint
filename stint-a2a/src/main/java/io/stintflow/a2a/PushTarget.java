package io.stintflow.a2a;

import java.net.URI;

/** Where a resident posts its push notifications, and the token it must present — exclusive to this task (SDD 4.8, RF11). */
public record PushTarget(URI url, String token) {
}
