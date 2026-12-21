package io.github.rpasco787.hopper.example;

/**
 * hopper-example-worker: cmd/worker's three queues on the Java worker SDK, with the same flags,
 * environment, log lines and exit codes.
 *
 * <p>SIGTERM and SIGINT start the drain from a shutdown hook, which waits for run()'s exit code
 * and halts with it. Without the halt a signalled JVM exits 143, where cmd/worker exits 0 after
 * a clean drain.
 */
public final class Main {
    private Main() {}

    public static void main(String[] args) {
        App app = new App(args, System.getenv(), System.out, System.err);
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().name("hopper-shutdown").unstarted(() -> {
            app.shutdown(); // starts the one deadline
            int code = app.awaitExit(app.shutdownTimeout().plusSeconds(5)); // main logs "worker stopped" first
            System.out.flush();
            System.err.flush();
            Runtime.getRuntime().halt(code);
        }));
        int code = app.run();
        System.exit(code); // runs the hook, which finds the code ready and halts with it
    }
}
