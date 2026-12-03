// Assign tasks to workers, find work for idle workers, and stop them at shutdown.

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

final class Scheduler implements AutoCloseable{
    enum Kind {FIFO, ROUND_ROBIN, STEAL}

    private final Kind policy;
    private final Thread[] workers;
    private final ConcurrentLinkedQueue<Runnable> sharedQueue = new ConcurrentLinkedQueue<>();
    private final List<ConcurrentLinkedQueue<Runnable>> localQueues = new ArrayList<>();
    private final WorkDeque[] deques;
    private final AtomicInteger nextTicket = new AtomicInteger();

    // Each worker stores its own ID. The main thread has no worker ID.
    private final ThreadLocal<Integer> workerId = new ThreadLocal<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    // The thread closing the scheduler writes this flag. Workers read it.
    private volatile boolean running = true;

    Scheduler(Kind policy, int workerCount){
        this.policy = policy;
        workers = new Thread[workerCount];
        deques = new WorkDeque[workerCount];

        for(int i = 0; i < workerCount; i++){
            localQueues.add(new ConcurrentLinkedQueue<>());
            deques[i] = new WorkDeque();
            int id = i;
            workers[i] = new Thread(() -> work(id), "worker-" + id);
        }

        // Start the workers after all queues are set up. A worker can steal as soon as it starts.
        for(Thread worker : workers){
            worker.start();
        }
    }

    void submit(Runnable task){
        Objects.requireNonNull(task);

        Integer submittingWorker = workerId.get();
        int targetWorker;

        // Keep spawned tasks with the worker that submitted them in stealing mode.
        // Otherwise, use the next ticket to pick a worker.
        if(policy == Kind.STEAL && submittingWorker != null){
            targetWorker = submittingWorker;
        } else {
            int ticket = nextTicket.getAndIncrement();
            targetWorker = Math.floorMod(ticket, workers.length);
        }

        switch(policy){
            case FIFO -> sharedQueue.add(task);
            case ROUND_ROBIN -> localQueues.get(targetWorker).add(task);
            case STEAL -> deques[targetWorker].push(task);
        }

        // Wake the selected worker if it is parked. With FIFO, any worker can take the task.
        LockSupport.unpark(workers[targetWorker]);
    }

    private Runnable take(int id){
        if(policy == Kind.FIFO){
            return sharedQueue.poll();
        }
        if(policy == Kind.ROUND_ROBIN){
            return localQueues.get(id).poll();
        }

        // Try this worker's own deque before looking for work to steal.
        Runnable task = deques[id].pop();
        if(task != null){
            return task;
        }

        // Check each other deque once, starting with the next worker.
        for(int offset = 1; offset < workers.length; offset++){
            int victim = (id + offset) % workers.length;
            task = deques[victim].steal();
            if(task != null){
                return task;
            }
        }
        return null;
    }

    private void work(int id){
        workerId.set(id);

        while(running){
            Runnable task = take(id);
            if(task == null){
                // Wait up to 50 microseconds before checking for work again.
                LockSupport.parkNanos(50_000);
                continue;
            }

            try{
                task.run();
            } catch(Throwable error){
                // Keep the first worker failure so the benchmark can report it.
                failure.compareAndSet(null, error);
            }
        }

        workerId.remove();
    }

    // Call this from a task running on a scheduler worker.
    int currentWorkerId(){
        return workerId.get();
    }

    void check(){
        Throwable error = failure.get();
        if(error != null){
            throw new AssertionError("Worker failed", error);
        }
    }

    @Override
    public void close() throws InterruptedException{
        running = false;

        // Wake parked workers so they can see the stop flag.
        for(Thread worker : workers){
            LockSupport.unpark(worker);
        }

        // Wait up to 5 seconds for each worker to exit.
        for(Thread worker : workers){
            worker.join(5000);
        }

        check();
    }
}