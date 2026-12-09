
package edu.project.stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class AppTest {

    @TempDir
    Path tempDir;

    private void processEvent(Worker worker, int eventId)
            throws Exception {

        Method method = Worker.class.getDeclaredMethod(
                "processEvent", String.class);

        method.setAccessible(true);

        SensorReading reading =
                SensorDataGenerator.generate(eventId);

        method.invoke(worker,
                eventId + ":" + reading.serialize());
    }

    private TemperatureState getState(Worker worker)
            throws Exception {

        Field field = Worker.class.getDeclaredField(
                "temperatureState");

        field.setAccessible(true);

        return (TemperatureState) field.get(worker);
    }

    private void saveCheckpoint(Worker worker, long checkpointId)
            throws Exception {

        Method method = Worker.class.getDeclaredMethod(
                "saveCheckpoint", long.class);

        method.setAccessible(true);
        method.invoke(worker, checkpointId);
    }

    @Test
    void duplicateEventDoesNotChangeWorkerState()
            throws Exception {

        CheckpointStore store = new CheckpointStore(tempDir);
        Worker worker = new Worker("Worker-1", store);

        processEvent(worker, 1);
        processEvent(worker, 2);

        String before = getState(worker).serialize();

        // Send a duplicate event.
        processEvent(worker, 2);

        assertEquals(2L, getState(worker).getCount());
        assertEquals(before, getState(worker).serialize());
        assertEquals(26.35,
                getState(worker).getAverage(), 0.0001);
    }

    @Test
    void olderEventDoesNotChangeWorkerState()
            throws Exception {

        CheckpointStore store = new CheckpointStore(tempDir);
        Worker worker = new Worker("Worker-1", store);

        processEvent(worker, 1);
        processEvent(worker, 2);
        processEvent(worker, 3);

        String before = getState(worker).serialize();

        // An older event arrives after event 3.
        processEvent(worker, 2);

        assertEquals(3L, getState(worker).getCount());
        assertEquals(before, getState(worker).serialize());
        assertEquals(29.5,
                getState(worker).getAverage(), 0.0001);
    }

    @Test
    void checkpointPersistsCorrectWorkerState()
            throws Exception {

        CheckpointStore store = new CheckpointStore(tempDir);
        Worker worker = new Worker("Worker-1", store);

        for (int i = 1; i <= 12; i++) {
            processEvent(worker, i);
        }

        saveCheckpoint(worker, 1L);

        CheckpointStore.WorkerSnapshot snapshot =
                store.restoreWorker("Worker-1", 1L);

        assertEquals(1L, snapshot.checkpointId());
        assertEquals(12L, snapshot.lastEventId());
        assertEquals(12L, snapshot.state().getCount());

        assertEquals(
                getState(worker).serialize(),
                snapshot.state().serialize());

        assertEquals(24.5, snapshot.state().getMin(), 0.0001);
        assertEquals(45.2, snapshot.state().getMax(), 0.0001);
        assertEquals(2L, snapshot.state().getHighTemperatureCount());
    }

    @Test
    void globalCheckpointRequiresAllWorkers()
            throws Exception {

        CheckpointStore store = new CheckpointStore(tempDir);

        Worker worker1 = new Worker("Worker-1", store);
        Worker worker2 = new Worker("Worker-2", store);
        Worker worker3 = new Worker("Worker-3", store);

        for (int i = 1; i <= 10; i++) {
            processEvent(worker1, i);
            processEvent(worker2, i);
            processEvent(worker3, i);
        }

        saveCheckpoint(worker1, 1L);
        saveCheckpoint(worker2, 1L);

        // Global commit must fail without Worker-3.
        assertThrows(java.io.IOException.class,
                () -> store.commitGlobal(1L, 10L));

        assertEquals(0L,
                store.latestGlobal().checkpointId());

        saveCheckpoint(worker3, 1L);

        store.commitGlobal(1L, 10L);

        assertEquals(1L,
                store.latestGlobal().checkpointId());

        assertEquals(10L,
                store.latestGlobal().lastEventId());
    }

    @Test
    void corruptedCheckpointIsRejected()
            throws Exception {

        CheckpointStore store = new CheckpointStore(tempDir);
        Worker worker = new Worker("Worker-1", store);

        for (int i = 1; i <= 10; i++) {
            processEvent(worker, i);
        }

        saveCheckpoint(worker, 1L);

        Path checkpoint = tempDir.resolve(
                "Worker-1-checkpoint-1.dat");

        byte[] contents = Files.readAllBytes(checkpoint);

        // Deliberately corrupt the checkpoint.
        contents[10] ^= 0x01;

        Files.write(checkpoint, contents);

        assertThrows(java.io.IOException.class,
                () -> store.restoreWorker("Worker-1", 1L));
    }
}
