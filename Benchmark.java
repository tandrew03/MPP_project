import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

// load generator for scheduler
public class Benchmark{
    private static final int REQUESTS = Integer.getInteger("mpp.requests", 10_000);
    private static final int WARMUP = Integer.getInteger("mpp.warmup", 1000);
    private static final int CHILDREN = 4;
    private static final long DEADLINE_MS = Long.getLong("mpp.deadlineMs", 10);
    private static final long DEADLINE_NS = TimeUnit.MILLISECONDS.toNanos(DEADLINE_MS);

    public static void main(String[] args) throws Exception {
        // Run the correctness tests when the only argument is test.
        if (args.length == 1 && args[0].equals("test")) {
            SchedulerTests.runAll();
            return;
        }
        // Read the benchmark settings from the command line.
        Scheduler.Kind policy = Scheduler.Kind.valueOf(args[0]);
        int workers = Integer.parseInt(args[1]);
        String workload = args[2];
        double rate = Double.parseDouble(args[3]);
        String durations = args.length >= 5 ? args[4] : "fixed";
        long seed = args.length == 6 ? Long.parseLong(args[5]) : 42;
        double[] samples = readSamples(durations);
        boolean nested = workload.equals("nested");

        try (Scheduler scheduler = new Scheduler(policy, workers)) {
            // Give the JVM a warm-up run before recording results.
            if (WARMUP > 0) {
                run(scheduler, makeWorkload(WARMUP, rate, durations, samples, seed + 1), nested, false);
            }
            // Print the settings first. The measured run finishes this CSV row.
            System.out.println("scheduler,workers,workload,rate,durations,seed,requests,rps,p50_us,p99_us,p999_us,miss_pct,arrival_to_submit_p99_us,gc_count,gc_ms");
            System.out.printf(Locale.ROOT, "%s,%d,%s,%.3f,%s,%d,",
                    policy, workers, workload, rate, samples == null ? durations : "empirical", seed);
            run(scheduler, makeWorkload(REQUESTS, rate, durations, samples, seed), nested, true);
        }
    }

    // Run the workload once. Warm-up uses the same code with printing off.
    private static void run(Scheduler scheduler, Workload workload, boolean nested,
                            boolean printResults) throws InterruptedException {
        long[] arrivals = workload.arrivals();
        long[] service = workload.service();
        int requests = arrivals.length;
        // These arrays use the same request IDs as the arrivals array.
        long[] latency = new long[requests];
        long[] arrivalToSubmit = new long[requests];
        CountDownLatch done = new CountDownLatch(requests);
        // Save the JVM totals so we can get the change across this run.
        long gcCountBefore = gcTotal(false);
        long gcMsBefore = gcTotal(true);
        // Give the arrival schedule a 20 ms lead-in.
        long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);

        // Follow the planned arrivals even if earlier requests are still running.
        for (int i = 0; i < requests; i++) {
            int id = i;
            long scheduled = start + arrivals[id];
            // Measure from the planned arrival so the wait before execution counts.
            Runnable finish = () -> {
                latency[id] = System.nanoTime() - scheduled;
                done.countDown();
            };

            waitUntil(scheduled);
            // Record how late the submitter was before putting the task in a queue.
            arrivalToSubmit[id] = System.nanoTime() - scheduled;
            scheduler.submit(() -> runRequest(scheduler, service[id], nested, finish));
        }

        // After submitting everything, give the remaining requests up to 120 seconds.
        if (!done.await(120, TimeUnit.SECONDS)) {
            scheduler.check();
            throw new IllegalStateException("Requests did not finish");
        }
        scheduler.check();
        long gcMs = gcTotal(true) - gcMsBefore;
        long collections = gcTotal(false) - gcCountBefore;
        if (!printResults) {
            return;
        }

        printMetrics(arrivals, latency, arrivalToSubmit, collections, gcMs);
    }

    // Run all the work here for an independent request.
    private static void runRequest(Scheduler scheduler, long durationNs, boolean nested, Runnable finish) {
        if (!nested) {
            spin(durationNs);
            finish.run();
            return;
        }

        // For a nested request, split the work between the parent and its children.
        long childWork = durationNs / (CHILDREN + 1);
        long parentWork = durationNs - CHILDREN * childWork;
        spin(parentWork);
        AtomicInteger remaining = new AtomicInteger(CHILDREN);
        for (int child = 0; child < CHILDREN; child++) {
            scheduler.submit(() -> {
                spin(childWork);
                // The last child finishes the whole request.
                if (remaining.decrementAndGet() == 0) {
                    finish.run();
                }
            });
        }
    }

    private record Workload(long[] arrivals, long[] service) {}

    // Make the arrival schedule and the amount of work for each request.
    private static Workload makeWorkload(int requests, double rate, String durations,
                                        double[] samples, long seed) {
        Random arrivalRnd = new Random(seed);
        // Use a different seed so duration sampling does not affect arrivals.
        long serviceSeed = seed + 1000;
        Random serviceRnd = new Random(serviceSeed);

        long[] arrivals = new long[requests];
        long[] service = new long[requests];
        long offset = 0;

        for (int id = 0; id < requests; id++) {
            // For Poisson arrivals, sample the gap and add it to the running offset.
            double u = arrivalRnd.nextDouble();
            double unitRateGap = -Math.log1p(-u);
            double gapNs = unitRateGap * 1e9 / rate;
            long wholeGapNs = Math.max(1, (long) gapNs);

            offset += wholeGapNs;
            arrivals[id] = offset;

            double serviceUs = 100;
            if (samples != null) {
                // Pick from the whole measured list, including the slow samples.
                int sampleIndex = serviceRnd.nextInt(samples.length);
                serviceUs = samples[sampleIndex];
            } else if (durations.equals("short")) {
                serviceUs = 20;
            } else if (durations.equals("lognormal")) {
                // The 0.5 shift gives the multiplier a mean of 1.
                double z = serviceRnd.nextGaussian();
                double multiplier = Math.exp(z - 0.5);
                serviceUs *= multiplier;
            }

            // Measurements in the sample file are in microseconds.
            long serviceNs = Math.round(serviceUs * 1000);
            service[id] = Math.max(1, serviceNs);
        }

        return new Workload(arrivals, service);
    }

    private static void printMetrics(long[] arrivals, long[] latency, long[] arrivalToSubmit,
                                    long collections, long gcMs) {
        int requests = latency.length;
        long elapsedNs = 0;
        int misses = 0;
        // Arrival plus latency gives the completion offset for each request.
        for (int i = 0; i < requests; i++) {
            elapsedNs = Math.max(elapsedNs, arrivals[i] + latency[i]);
            if (latency[i] > DEADLINE_NS) {
                misses++;
            }
        }
        Arrays.sort(latency);
        Arrays.sort(arrivalToSubmit);
        System.out.printf(Locale.ROOT, "%d,%.2f,%.2f,%.2f,%.2f,%.4f,%.2f,%d,%d%n",
                requests, requests * 1e9 / elapsedNs, percentileUs(latency, 0.50),
                percentileUs(latency, 0.99), percentileUs(latency, 0.999),
                100.0 * misses / requests, percentileUs(arrivalToSubmit, 0.99), collections, gcMs);
    }

    private static double[] readSamples(String durations) throws Exception {
        if (durations.equals("fixed") || durations.equals("short") || durations.equals("lognormal")) {
            return null;
        }
        try (var lines = Files.lines(Path.of(durations))) {
            double[] samples = lines.filter(line -> !line.isBlank())
                    .mapToDouble(Double::parseDouble).toArray();
            if (samples.length == 0) {
                throw new IllegalArgumentException("Duration file is empty");
            }
            for (double sample : samples) {
                if (!Double.isFinite(sample) || sample <= 0) {
                    throw new IllegalArgumentException("Durations must be positive microseconds");
                }
            }
            return samples;
        }
    }

    // Park for most of the wait and spin when the planned arrival is close.
    private static void waitUntil(long time) {
        long remaining;
        while ((remaining = time - System.nanoTime()) > 0) {
            if (remaining > 100_000) {
                LockSupport.parkNanos(remaining - 50_000);
            } else {
                Thread.onSpinWait();
            }
        }
    }

    // Use a spin loop to replay the requested amount of work.
    private static void spin(long duration) {
        long start = System.nanoTime();
        while (System.nanoTime() - start < duration) {
            Thread.onSpinWait();
        }
    }

    // Get the nearest-rank percentile and convert the result to microseconds.
    private static double percentileUs(long[] sorted, double fraction) {
        int index = (int) Math.ceil(fraction * sorted.length) - 1;
        return sorted[index] / 1000.0;
    }

    // Read either the total GC collection count or total GC time in milliseconds.
    private static long gcTotal(boolean time) {
        long total = 0;
        for (var collector : ManagementFactory.getGarbageCollectorMXBeans()) {
            long value = time ? collector.getCollectionTime() : collector.getCollectionCount();
            total += Math.max(0, value);
        }
        return total;
    }
}
