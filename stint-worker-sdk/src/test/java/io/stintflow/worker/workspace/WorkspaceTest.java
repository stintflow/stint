package io.stintflow.worker.workspace;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.stintflow.spi.BlobNotFoundException;
import io.stintflow.spi.BlobStore;

/** SDD 4.11: a copy per invocation, the change back as a patch, and the integration of the patches with the tests as the gate. */
class WorkspaceTest {

    static final class Blobs implements BlobStore {
        final Map<URI, byte[]> data = new ConcurrentHashMap<>();

        @Override
        public CompletionStage<URI> put(byte[] bytes, String key) {
            URI uri = URI.create("mem://" + key);
            data.put(uri, bytes);
            return CompletableFuture.completedFuture(uri);
        }

        @Override
        public CompletionStage<byte[]> get(URI ref) {
            byte[] bytes = data.get(ref);
            return bytes == null ? CompletableFuture.failedFuture(new BlobNotFoundException(ref, "absent"))
                    : CompletableFuture.completedFuture(bytes);
        }

        @Override
        public CompletionStage<Void> delete(URI ref) {
            data.remove(ref);
            return CompletableFuture.completedFuture(null);
        }
    }

    @TempDir
    Path tmp;

    Path origin;
    Path work;
    String base;
    final Blobs blobs = new Blobs();

    static String git(Path dir, String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("git", "-c", "user.name=t", "-c", "user.email=t@example.com",
                "-c", "core.autocrlf=false"));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
        String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (process.waitFor() != 0) {
            throw new IOException("git " + String.join(" ", args) + ": " + out);
        }
        return out.strip();
    }

    @BeforeEach
    void repository() throws Exception {
        Assumptions.assumeTrue(gitAvailable(), "git is required");
        origin = Files.createDirectories(tmp.resolve("origin"));
        work = Files.createDirectories(tmp.resolve("work"));
        git(origin, "init", "-q");
        write(origin, "src/A.txt", "a1\na2\na3\n");
        write(origin, "src/B.txt", "b1\nb2\nb3\n");
        write(origin, "tests/frozen.txt", "frozen\n");
        write(origin, "docs/x.md", "doc\n");
        git(origin, "add", "-A");
        git(origin, "commit", "-q", "-m", "base");
        base = git(origin, "rev-parse", "HEAD");
    }

    private static boolean gitAvailable() {
        try {
            return new ProcessBuilder("git", "--version").start().waitFor() == 0;
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    static void write(Path root, String file, String text) throws IOException {
        Path target = root.resolve(file);
        Files.createDirectories(target.getParent());
        Files.writeString(target, text, StandardCharsets.UTF_8);
    }

    /** The patch a task would produce: a workspace, one edit, the diff. */
    private byte[] patchOf(String id, String file, String text) throws Exception {
        try (Workspace workspace = Workspace.create(origin, base, List.of("**"), work)) {
            write(workspace.dir(), file, text);
            return blobs.get(workspace.patch(blobs, "patches/" + id).ref()).toCompletableFuture().join();
        }
    }

    private Integration integration(int maxRetries, List<String> frozen) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> acceptance = List.of(java, "-cp", System.getProperty("java.class.path"),
                "io.stintflow.worker.workspace.AcceptanceMain", tmp.resolve("runs.txt").toString());
        return Integration.open(origin, base, work, new Integration.Config(maxRetries, acceptance, frozen));
    }

    private long runs() throws IOException {
        return Files.exists(tmp.resolve("runs.txt")) ? Files.readAllLines(tmp.resolve("runs.txt")).size() : 0;
    }

    /** CA1 */
    @Test
    void three_tasks_write_in_separate_copies_and_nothing_is_written_to_the_origin() throws Exception {
        String refs = git(origin, "for-each-ref");
        List<Workspace> workspaces = new ArrayList<>();
        for (String file : List.of("src/A.txt", "src/B.txt", "docs/x.md")) {
            Workspace workspace = Workspace.create(origin, base, List.of("**"), work);
            workspaces.add(workspace);
            write(workspace.dir(), file, "changed " + file + "\n");
        }

        assertThat(workspaces).extracting(Workspace::dir).doesNotHaveDuplicates();
        assertThat(git(origin, "status", "--porcelain")).isEmpty();
        assertThat(git(origin, "rev-parse", "HEAD")).isEqualTo(base);
        assertThat(git(origin, "for-each-ref")).isEqualTo(refs);
        assertThat(origin.resolve(".git/worktrees")).doesNotExist();
        assertThat(Files.readString(origin.resolve("src/A.txt"))).isEqualTo("a1\na2\na3\n");
        for (Workspace workspace : workspaces) {
            assertThat(git(workspace.dir(), "rev-parse", "HEAD")).isEqualTo(base);
            workspace.close();
        }
    }

    /** RF2 */
    @Test
    void the_result_is_a_patch_in_the_blob_store_and_an_untouched_copy_gives_an_empty_one() throws Exception {
        try (Workspace workspace = Workspace.create(origin, base, List.of("src/**"), work)) {
            assertThat(workspace.patch(blobs, "patches/none").empty()).isTrue();

            write(workspace.dir(), "src/A.txt", "a1\nCHANGED\na3\n");
            write(workspace.dir(), "src/New.txt", "new\n");
            Patch patch = workspace.patch(blobs, "patches/t1");

            assertThat(patch.empty()).isFalse();
            assertThat(patch.files()).containsExactlyInAnyOrder("src/A.txt", "src/New.txt");
            assertThat(new String(blobs.data.get(patch.ref()), StandardCharsets.UTF_8)).contains("+CHANGED", "+new");
        }
    }

    /** CA6 */
    @Test
    void the_copy_is_removed_when_the_invocation_ends() throws Exception {
        Workspace workspace = Workspace.create(origin, base, List.of("**"), work);
        Path dir = workspace.dir();
        assertThat(dir).isDirectory();

        workspace.close();

        assertThat(dir).doesNotExist();
    }

    /** CA2 and RF4: patches that do not conflict are integrated in order, and the tests run after each and at the end. */
    @Test
    void two_patches_that_do_not_conflict_are_integrated_and_the_tests_run_after_each_and_at_the_end() throws Exception {
        byte[] first = patchOf("t1", "src/A.txt", "a1\nA-CHANGED\na3\n");
        byte[] second = patchOf("t2", "src/B.txt", "b1\nB-CHANGED\nb3\n");
        Integration integration = integration(2, List.of());

        Integration.Outcome one = integration.apply("t1", first, List.of("src/**"));
        Integration.Outcome two = integration.apply("t2", second, List.of("src/**"));
        Integration.Result result = integration.finish();

        assertThat(one).isInstanceOf(Integration.Applied.class);
        assertThat(two).isInstanceOf(Integration.Applied.class);
        assertThat(result.applied()).containsExactly("t1", "t2");
        assertThat(result.testsPassed()).isTrue();
        assertThat(runs()).isEqualTo(3);
        assertThat(Files.readString(integration.dir().resolve("src/A.txt"))).contains("A-CHANGED");
        assertThat(Files.readString(integration.dir().resolve("src/B.txt"))).contains("B-CHANGED");
        assertThat(git(integration.dir(), "rev-parse", "--abbrev-ref", "HEAD")).isEqualTo(integration.branch());
        integration.discard();
    }

    /** CA3 */
    @Test
    void a_patch_in_conflict_comes_back_with_the_new_base_and_after_n_goes_to_a_checkpoint() throws Exception {
        byte[] first = patchOf("t1", "src/A.txt", "a1\nONE\na3\n");
        byte[] second = patchOf("t2", "src/A.txt", "a1\nTWO\na3\n");
        Integration integration = integration(2, List.of());
        integration.apply("t1", first, List.of("src/**"));
        String head = git(integration.dir(), "rev-parse", "HEAD");

        Integration.Outcome firstTry = integration.apply("t2", second, List.of("src/**"));
        Integration.Outcome secondTry = integration.apply("t2", second, List.of("src/**"));

        assertThat(firstTry).isEqualTo(new Integration.Conflict("t2", head, 1, false));
        assertThat(secondTry).isEqualTo(new Integration.Conflict("t2", head, 2, true));
        assertThat(git(integration.dir(), "rev-parse", "HEAD")).isEqualTo(head);
        assertThat(git(integration.dir(), "status", "--porcelain")).isEmpty();
        integration.discard();
    }

    /** CA4, RF7 */
    @Test
    void a_patch_outside_the_write_scope_is_refused() throws Exception {
        byte[] patch = patchOf("t1", "docs/x.md", "changed\n");
        Integration integration = integration(2, List.of());
        String head = git(integration.dir(), "rev-parse", "HEAD");

        Integration.Outcome outcome = integration.apply("t1", patch, List.of("src/**"));

        assertThat(outcome).isInstanceOfSatisfying(Integration.Refused.class,
                refused -> assertThat(refused.reason()).contains("docs/x.md", "src/**"));
        assertThat(git(integration.dir(), "rev-parse", "HEAD")).isEqualTo(head);
        integration.discard();
    }

    /** RF4: the tests that are the gate are frozen. */
    @Test
    void a_patch_that_touches_a_frozen_test_is_refused() throws Exception {
        byte[] patch = patchOf("t1", "tests/frozen.txt", "weaker\n");
        Integration integration = integration(2, List.of("tests/frozen.txt"));

        Integration.Outcome outcome = integration.apply("t1", patch, List.of("**"));

        assertThat(outcome).isInstanceOfSatisfying(Integration.Refused.class,
                refused -> assertThat(refused.reason()).contains("frozen", "tests/frozen.txt"));
        integration.discard();
    }

    /** RF4: a patch that breaks the acceptance tests is taken back out. */
    @Test
    void a_patch_that_fails_the_acceptance_tests_is_not_kept() throws Exception {
        byte[] bad = patchOf("t1", "FAIL", "x\n");
        byte[] good = patchOf("t2", "src/B.txt", "b1\nB-CHANGED\nb3\n");
        Integration integration = integration(2, List.of());
        String head = git(integration.dir(), "rev-parse", "HEAD");

        Integration.Outcome failed = integration.apply("t1", bad, List.of("**"));
        Integration.Outcome kept = integration.apply("t2", good, List.of("**"));

        assertThat(failed).isInstanceOf(Integration.TestsFailed.class);
        assertThat(integration.dir().resolve("FAIL")).doesNotExist();
        assertThat(kept).isInstanceOf(Integration.Applied.class);
        assertThat(integration.finish().applied()).containsExactly("t2");
        assertThat(git(integration.dir(), "rev-parse", "HEAD~1")).isEqualTo(head);
        integration.discard();
    }

    /** CA5, RF5 and CA6 for the integration branch. */
    @Test
    void nothing_is_pushed_and_the_integration_stays_until_it_is_discarded() throws Exception {
        String refs = git(origin, "for-each-ref");
        Integration integration = integration(2, List.of());
        integration.apply("t1", patchOf("t1", "src/A.txt", "a1\nA-CHANGED\na3\n"), List.of("**"));
        integration.finish();

        assertThatThrownBy(() -> git(integration.dir(), "push", "origin", "HEAD")).isInstanceOf(IOException.class);
        assertThat(git(origin, "for-each-ref")).isEqualTo(refs);
        assertThat(git(origin, "status", "--porcelain")).isEmpty();
        assertThat(integration.dir()).isDirectory();

        Path dir = integration.dir();
        integration.discard();
        assertThat(dir).doesNotExist();
    }

    /** RF7: the scope of the write is what the contract's {@code write(glob)} tools say. */
    @Test
    void the_write_scope_comes_from_the_write_tools_of_the_contract() {
        assertThat(WorkspaceSpec.writeScope(List.of("read", "write(src/**)", "shell(mvn)", "write(docs/adr/**)")))
                .containsExactly("src/**", "docs/adr/**");
        assertThat(WorkspaceSpec.writeScope(List.of("read"))).isEmpty();
    }

    /** RF3, spec section 4: the engine step. */
    @Test
    void the_integrate_patches_handler_applies_the_patches_in_the_order_of_the_plan() throws Exception {
        URI one = blobs.put(patchOf("t1", "src/A.txt", "a1\nA-CHANGED\na3\n"), "p/t1").toCompletableFuture().join();
        URI two = blobs.put(patchOf("t2", "src/A.txt", "a1\nOTHER\na3\n"), "p/t2").toCompletableFuture().join();
        var input = io.stintflow.wire.Json.obj().put("repo", origin.toString()).put("base", base)
                .put("workRoot", work.toString()).put("maxRetries", 2);
        input.putArray("writeScope").add("src/**");
        input.putArray("patches").addObject().put("id", "t1").put("ref", one.toString());
        input.withArray("patches").addObject().put("id", "t2").put("ref", two.toString());
        IntegratePatchesHandler handler = new IntegratePatchesHandler(blobs);

        var out = handler.execute(new io.stintflow.worker.TaskContext("/do/1/integrate", "i-1", "c-1", 1, input,
                new io.stintflow.spi.WorkflowRef("ns", "wf", "1.0.0"), "chn", io.stintflow.spi.Lineage.NONE, null, null,
                new io.stintflow.worker.TaskReport())).toCompletableFuture().join();

        assertThat(out.get("applied")).extracting(n -> n.asText()).containsExactly("t1");
        assertThat(out.get("conflicts")).hasSize(1);
        assertThat(out.get("conflicts").get(0).get("id").asText()).isEqualTo("t2");
        assertThat(out.get("conflicts").get(0).get("newBase").asText()).hasSize(40);
        assertThat(out.get("tests").get("passed").asBoolean()).isTrue();
        Path dir = Path.of(out.get("integrationRef").asText());
        assertThat(dir).isDirectory();
        new Integration.Handle(dir).discard();
    }
}
