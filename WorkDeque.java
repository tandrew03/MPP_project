final class WorkDeque{
    private Runnable[] items = new Runnable[16];
    // head points to oldest task
    private int head;
    // size counts occupied slots
    private int size;

    // All three methods qcquire the same deque object's monitor.
    // Only one thread changes a slot or an index at a time.
    synchronized void push(Runnable task){
        if(size == items.length){
            // inc size
            Runnable[] larger = new Runnable[items.length * 2];
            for(int i = 0; i < size; i ++){
                larger[i] = items[(head + i) % items.length];
            }
            items = larger;
            head = 0;
        }
        items[(head + size) % items.length] = task;
        size++;
    }

    // An owner removes the newest task from the tail.
    synchronized Runnable pop(){
        if(size == 0){
            return null;
        }
        size--;
        int tail = (head + size) % items.length;
        Runnable task = items[tail];
        items[tail] = null;
        return task;
    }

    // An idle worker removes the oldest task from the head.
    synchronized Runnable steal(){
        if (size == 0){
            return null;
        }
        Runnable task = items[head];
        items[head] = null;
        head = (head + 1) % items.length;
        size--;
        return task;
    }
}