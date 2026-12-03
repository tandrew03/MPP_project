import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

// Check deque behavior and nested task execution. Run with java Benchmark test.
final class SchedulerTests{
    static void runAll() throws Exception{
        testDequeOrder();
        testConcurrentRemoval();

        int[] workerCounts = {1, 2, 4, 8};
        for(Scheduler.Kind policy : Scheduler.Kind.values()){
            for(int workers : workerCounts){
                testNestedTasks(policy, workers);
            }
        }

        System.out.println("ALL TESTS PASSED");
    }

    private static void testDequeOrder(){
        WorkDeque deque = new WorkDeque();
        Runnable oldTask = () -> {};
        Runnable newTask = () -> {};

        require(deque.pop() == null && deque.steal() == null, "Empty deque");

        // The owner takes the newest task. A thief takes the oldest one.
        deque.push(oldTask);
        deque.push(newTask);
        require(deque.pop() == newTask, "Owner should take the newest task");
        require(deque.steal() == oldTask, "Thief should take the oldest task");

        // Push 10 tasks and steal 7 so the head moves and 3 old tasks remain.
        for(int i = 0; i < 10; i++){
            deque.push(oldTask);
        }
        for(int i = 0; i < 7; i++){
            require(deque.steal() == oldTask, "Old task before wraparound");
        }

        // The new pushes wrap around the array and then force it to grow.
        for(int i = 0; i < 100; i++){
            deque.push(newTask);
        }

        // The 3 old tasks should still come out before any of the new ones.
        for(int i = 0; i < 3; i++){
            require(deque.steal() == oldTask, "Resize must preserve order");
        }
        for(int i = 0; i < 100; i++){
            require(deque.steal() == newTask, "Resize must preserve tasks");
        }

        require(deque.pop() == null, "Deque should be empty");
        System.out.println("PASS deque order, wraparound, and resize");
    }

    private static void testConcurrentRemoval() throws InterruptedException{
        WorkDeque deque = new WorkDeque();
        int tasks = 50_000;
        AtomicIntegerArray seen = new AtomicIntegerArray(tasks);

        // Each task increments its own slot. A 0 means it was lost.
        // Anything above 1 means it ran more than once.
        for(int i = 0; i < tasks; i++){
            int id = i;
            deque.push(() -> seen.incrementAndGet(id));
        }

        // The owner and thief remove tasks from opposite ends of the same deque.
        Thread owner = new Thread(() -> drain(deque, true), "owner");
        Thread thief = new Thread(() -> drain(deque, false), "thief");

        // If either thread hangs, it won't keep the JVM alive after the test fails.
        owner.setDaemon(true);
        thief.setDaemon(true);

        owner.start();
        thief.start();
        owner.join(15_000);
        thief.join(15_000);

        require(!owner.isAlive() && !thief.isAlive(), "Concurrent removal timed out");
        requireExactlyOnce(seen);
        require(deque.steal() == null, "Deque should be empty after both threads finish");
        System.out.println("PASS concurrent pop and steal");
    }

    private static void drain(WorkDeque deque, boolean owner){
        while(true){
            Runnable task = owner ? deque.pop() : deque.steal();
            if(task == null){
                return;
            }
            task.run();
        }
    }

    private static void testNestedTasks(Scheduler.Kind policy, int workers)
            throws InterruptedException{
        int parents = 2_000;
        int childrenPerParent = 5;
        int totalChildren = parents * childrenPerParent;
        AtomicIntegerArray seen = new AtomicIntegerArray(totalChildren);
        CountDownLatch done = new CountDownLatch(totalChildren);

        try(Scheduler scheduler = new Scheduler(policy, workers)){
            for(int i = 0; i < parents; i++){
                int parentId = i;

                // Each parent submits five children from inside a worker thread.
                scheduler.submit(() -> {
                    for(int child = 0; child < childrenPerParent; child++){
                        // Give each child its own slot across all parents.
                        int id = parentId * childrenPerParent + child;
                        scheduler.submit(() -> {
                            seen.incrementAndGet(id);
                            done.countDown();
                        });
                    }
                });
            }

            // The latch tells us when enough tasks finished. The counters check which ones ran.
            require(done.await(15, TimeUnit.SECONDS), "Scheduler timed out: " + policy);
            scheduler.check();
        }

        requireExactlyOnce(seen);
        System.out.println("PASS " + policy + " threads=" + workers + " nested exactly-once");
    }

    private static void requireExactlyOnce(AtomicIntegerArray seen){
        for(int id = 0; id < seen.length(); id++){
            int runs = seen.get(id);
            require(runs == 1, "Task " + id + " ran " + runs + " times");
        }
    }

    // Check this even when Java assertions are disabled.
    private static void require(boolean condition, String message){
        if(!condition){
            throw new AssertionError(message);
        }
    }
}