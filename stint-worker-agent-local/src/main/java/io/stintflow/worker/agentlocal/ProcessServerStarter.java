package io.stintflow.worker.agentlocal;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Starts a model server as a subprocess ({@code llama-server}, {@code ollama serve}) and calls it ready when its
 * OpenAI-compatible {@code GET <endpoint>/models} answers 200. Not exercised against a real server in this repository's
 * tests (SDD 4.9, CA6 is the contract test on the machine that has the models).
 */
public final class ProcessServerStarter implements ServerStarter {

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();

    @Override
    public Running start(ModelServerSpec spec) {
        Process process;
        try {
            process = new ProcessBuilder(spec.command()).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        } catch (IOException e) {
            throw new ModelServerFailed(spec.id() + " could not start: " + e.getMessage());
        }
        return new Running() {
            @Override
            public boolean ready() {
                if (!process.isAlive()) {
                    throw new ModelServerFailed(spec.id() + " ended with exit code " + process.exitValue());
                }
                try {
                    HttpResponse<Void> response = http.send(HttpRequest.newBuilder(
                            URI.create(spec.endpoint().toString().replaceAll("/+$", "") + "/models"))
                            .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.discarding());
                    return response.statusCode() == 200;
                } catch (IOException e) {
                    return false;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }

            @Override
            public void stop() {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
            }
        };
    }
}
