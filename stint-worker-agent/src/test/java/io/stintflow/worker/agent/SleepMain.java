package io.stintflow.worker.agent;

/** A test process: sleeps for a minute, or says hello and ends. */
public final class SleepMain {
    public static void main(String[] args) throws Exception {
        if (args.length > 0) {
            System.out.println("hello");
            return;
        }
        Thread.sleep(60_000);
    }
}
