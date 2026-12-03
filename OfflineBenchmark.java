import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

public class OfflineBenchmark{
    public static void main(String[] args) throws Exception {
        // First we have to parse the arguments from the command line
        // There should be 8 arguments.
        // java, OfflineBenchmark, policy, workers, rate, requests, deadline_ms, inputs.txt, handler.py, output_dir
        // error handling is skipped here, feel fre to add if you want

        // Start parsing the command line arguments here
        Scheduler.Kind policy = Scheduler.Kind.valueOf(args[0]);
        int workers = Integer.parseInt(args[1]);
        double rate = Double.parseDouble(args[2]);
        int requests = Integer.parseInt(args[3]);
        double deadlineMs = Double.parseDouble(args[4]);
        Path manifest = Path.of(args[5]);
        Path handler = Path.of(args[6]);
        Path output = Path.of(args[7]);
        // parsing is done
        // can add error handing for checking if workers, requests, rate, and deadline are positive. I used this for testing
        //*
        // if (workers < 1 || requests < 1 || !Doouble.isFinite(rate) || rate <= 0 || !Double.isFinite(deadlineMs) || deadlineMs <= 0){
        //      throw new IllegalArgumentException("Check argument inputs for validity");
        // } 
        //*

        // count how many entries are in the manifest (.wav)
        // manifest is the 6th CL arg
        int inputs = 0;
        for (String line : Files.readAllLines(manifest)) {
            if (!line.isBlank()) {
                inputs++;
            }
        }
        final int inputCount = inputs;
        if (inputCount == 0) {
            throw new IllegalArgumentException("Audio manifest has no entries");
        }
        // Create the output directory
        Files.createDirectory(output);

        // Initialize arrays for processes and I/O
        // All arrays share the same worker index here
        Process[] processes = new Process[workers]; // -> access to worker i's python process
        // writer java -> python stdin
        BufferedReader[] reps = new BufferedReader[workers];
        // reader python stdout -> java
        BufferedWriter[] cmds = new BufferedWriter[workers];
        String py = System.getenv().getOrDefault("MPP_PYTHON", "python3");

        // Start the processes for the workers and set up communication
        try{
            for (int i = 0; i < workers; i++) {
                // start one Python proc for each java worker
                ProcessBuilder builder = new ProcessBuilder(
                    py,
                    "-u", // dont buffer output
                    "offline_worker.py",
                    handler.toString(),
                    manifest.toString()
                );

                // python stderr -> java stderr
                builder.redirectError(ProcessBuilder.Redirect.INHERIT);
                // start python
                processes[i] = builder.start();
                // set up comms
                reps[i] = processes[i].inputReader();
                cmds[i] = processes[i].outputWriter();
            }

            // wait for the workers to be ready before giving tasks
            for (BufferedReader rep : reps) {
                // Python should send READY after loading model adn warming up
                // put a timeout on a blocking read with CompletableFuture
                CompletableFuture<String> ready = CompletableFuture.supplyAsync(() -> {
                    try {
                        return rep.readLine();
                    } catch (IOException error) {
                        throw new CompletionException(error);
                    }
                });
                // Wait for the "READY" signal with a timeout
                if (!"READY".equals(ready.get(120, TimeUnit.SECONDS))) {
                    throw new IOException("Inference worker exited during startup or warm-up");
                }
            }

            // Generate arrival time for requests base on Poisson process (in professor email)
            // Poisson arrival process models requests at an average rate
            Random rnd = new Random(5510);
            long[] arrivals = new long[requests];
            long offset = 0;

            for (int id = 0; id < requests; id++) {
                double u = rnd.nextDouble();
                double gs = -Math.log1p(-u) / rate;
                long gns = Math.max(1, (long) (gs * 1e9));

                offset += gns;
                arrivals[id] = offset;
            }

            // Arrays to track timing metrics
            long[] arrivalToWorker = new long[requests];
            long[] pyInHandler = new long[requests];
            long[] latency = new long[requests];
            CountDownLatch done = new CountDownLatch(requests);
            long startUptimeMs;
            long endUptimeMs;

            // start the java workers
            // Use a Scheduler to manage request submission and worker assignment
            try (Scheduler scheduler = new Scheduler(policy, workers)) {
                long start = System.nanoTime();
                startUptimeMs = ManagementFactory.getRuntimeMXBean().getUptime();
                // Submit requests according to the arrival schedule
                try {
                    for (int i = 0; i < requests; i++) {
                        int id = i;
                        long scheduled = start + arrivals[id];
                        waitUntil(scheduled);
                        scheduler.check();
                        scheduler.submit(() -> {
                            try {
                                int worker = scheduler.currentWorkerId();
                                arrivalToWorker[id] = System.nanoTime() - scheduled;
                                cmds[worker].write(Integer.toString(id % inputCount));
                                cmds[worker].newLine();
                                cmds[worker].flush();
                                String reply = reps[worker].readLine();
                                if (reply == null) {
                                    throw new IOException("Inference worker exited");
                                }
                                pyInHandler[id] = Long.parseLong(reply);
                                latency[id] = System.nanoTime() - scheduled;
                            } catch (IOException error) {
                                throw new CompletionException(error);
                            } finally {
                                done.countDown();
                            }
                        });
                    }

                    // Wait for all requests to complete with a timeout
                    if (!done.await(120, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting for inference requests");
                    }
                    scheduler.check();
                    // Validate that all requests completed successfully
                    for (long time : latency) {
                        if (time <= 0) {
                            throw new IllegalStateException("An inference request failed");
                        }
                    }
                    endUptimeMs = ManagementFactory.getRuntimeMXBean().getUptime();
                } finally {
                    stop(processes);
                }
            }

            // Write metrics to output file
            long end = 0;
            int misses = 0;
            try (BufferedWriter rows = Files.newBufferedWriter(output.resolve("requests.csv"));
                 BufferedWriter durations = Files.newBufferedWriter(output.resolve("durations_us.txt"))) {
                rows.write("request,input_index,scheduled_us,arrival_to_worker_us,py_in_handler_us,latency_us\n");
                for (int id = 0; id < requests; id++) {
                    end = Math.max(end, arrivals[id] + latency[id]);
                    if (latency[id] > deadlineMs * 1e6) {
                        misses++;
                    }
                    rows.write(String.format(Locale.ROOT, "%d,%d,%.3f,%.3f,%.3f,%.3f%n", id,
                            id % inputCount, arrivals[id] / 1000.0, arrivalToWorker[id] / 1000.0,
                            pyInHandler[id] / 1000.0, latency[id] / 1000.0));
                    durations.write(String.format(Locale.ROOT, "%.3f%n", pyInHandler[id] / 1000.0));
                }
            }

            // Sort latency metrics and print summary statistics
            Arrays.sort(latency);
            System.out.println("policy,workers,offered_rps,requests,deadline_ms,throughput_rps,p50_us,p99_us,p999_us,miss_pct,jvm_start_ms,jvm_end_ms");
            System.out.printf(Locale.ROOT, "%s,%d,%.3f,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d%n",
                    policy, workers, rate, requests, deadlineMs, requests * 1e9 / end,
                    percentileUs(latency, .50), percentileUs(latency, .99),
                    percentileUs(latency, .999), 100.0 * misses / requests,
                    startUptimeMs, endUptimeMs);
        } finally {
            stop(processes);
        }
    }

    // Stop all worker processes
    private static void stop(Process[] processes) {
        for (Process process : processes) {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    // Wait for all workers to signal readiness
    private static void waitUntil(long target) {
        long left;
        while ((left = target - System.nanoTime()) > 0) {
            if (left > 100_000) {
                LockSupport.parkNanos(left - 50_000);
            } else {
                Thread.onSpinWait();
            }
        }
    }

    // Calculate the specified percentile from a sorted array of latencies
    private static double percentileUs(long[] sorted, double fraction) {
        int index = (int) Math.ceil(sorted.length * fraction) - 1;
        return sorted[index] / 1000.0;
    }
}