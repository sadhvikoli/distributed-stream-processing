
package edu.project.stream;

import java.io.*;
import java.nio.file.*;
import java.util.List;
import java.util.zip.CRC32;

public final class CheckpointStore {

    private static final int WORKER_MAGIC = 0x53454E31;
    private static final int GLOBAL_MAGIC = 0x474C4231;

    private static final List<String> WORKERS = List.of(
            "Worker-1", "Worker-2", "Worker-3"
    );

    private final Path directory;

    public record WorkerSnapshot(
            long checkpointId,
            long lastEventId,
            TemperatureState state
    ) {}

    public record GlobalCheckpoint(
            long checkpointId,
            long lastEventId
    ) {}

    public CheckpointStore() throws IOException {
        this(Path.of("integrated-checkpoints"));
    }

    public CheckpointStore(Path directory) throws IOException {
        this.directory = directory;
        Files.createDirectories(directory);
    }

    private Path workerPath(String workerId, long checkpointId) {

        if (!WORKERS.contains(workerId)) {
            throw new IllegalArgumentException(
                    "Unknown worker: " + workerId);
        }

        if (checkpointId <= 0) {
            throw new IllegalArgumentException(
                    "Invalid checkpoint ID");
        }

        return directory.resolve(
                workerId + "-checkpoint-" + checkpointId + ".dat"
        );
    }

    // ==================== WORKER SNAPSHOT ====================

    public long saveWorker(
            String workerId,
            long checkpointId,
            long lastEventId,
            TemperatureState state
    ) throws IOException {

        if (lastEventId < 0 || state.getCount() != lastEventId) {
            throw new IOException("Invalid worker state or offset");
        }

        Path destination = workerPath(workerId, checkpointId);

        ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        try (DataOutputStream output =
                     new DataOutputStream(buffer)) {

            output.writeInt(WORKER_MAGIC);
            output.writeUTF(workerId);
            output.writeLong(checkpointId);
            output.writeLong(lastEventId);
            output.writeUTF(state.serialize());
        }

        writeAtomic(destination, buffer.toByteArray());

        return Files.size(destination);
    }

    public WorkerSnapshot restoreWorker(
            String workerId,
            long checkpointId
    ) throws IOException {

        Path path = workerPath(workerId, checkpointId);

        byte[] payload = readVerified(path);

        try (DataInputStream input = new DataInputStream(
                new ByteArrayInputStream(payload))) {

            if (input.readInt() != WORKER_MAGIC) {
                throw new IOException("Invalid worker checkpoint header");
            }

            String storedWorker = input.readUTF();
            long storedCheckpoint = input.readLong();
            long lastEventId = input.readLong();

            TemperatureState state =
                    TemperatureState.deserialize(input.readUTF());

            if (!storedWorker.equals(workerId)
                    || storedCheckpoint != checkpointId
                    || lastEventId < 0
                    || state.getCount() != lastEventId
                    || input.available() != 0) {

                throw new IOException(
                        "Invalid worker checkpoint: " + path);
            }

            return new WorkerSnapshot(
                    checkpointId,
                    lastEventId,
                    state
            );

        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid serialized state", e);
        }
    }

    // ==================== GLOBAL CHECKPOINT ====================

    public synchronized long commitGlobal(
            long checkpointId,
            long lastEventId
    ) throws IOException {

        GlobalCheckpoint previous = latestGlobal();

        if (checkpointId <= previous.checkpointId()
                || lastEventId < previous.lastEventId()) {
            throw new IOException("Checkpoint progress regression");
        }

        long totalBytes = 0;
        String expectedState = null;

        for (String workerId : WORKERS) {

            WorkerSnapshot snapshot =
                    restoreWorker(workerId, checkpointId);

            if (snapshot.lastEventId() != lastEventId) {
                throw new IOException(
                        "Inconsistent checkpoint offset: " + workerId);
            }

            String serialized = snapshot.state().serialize();

            if (expectedState == null) {
                expectedState = serialized;
            } else if (!expectedState.equals(serialized)) {
                throw new IOException(
                        "Inconsistent checkpoint state: " + workerId);
            }

            totalBytes += Files.size(
                    workerPath(workerId, checkpointId));
        }

        ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        try (DataOutputStream output =
                     new DataOutputStream(buffer)) {

            output.writeInt(GLOBAL_MAGIC);
            output.writeLong(checkpointId);
            output.writeLong(lastEventId);
        }

        writeAtomic(
                directory.resolve("latest-global.dat"),
                buffer.toByteArray()
        );

        return totalBytes;
    }

    public GlobalCheckpoint latestGlobal() throws IOException {

        Path path = directory.resolve("latest-global.dat");

        if (Files.notExists(path)) {
            return new GlobalCheckpoint(0, 0);
        }

        byte[] payload = readVerified(path);

        try (DataInputStream input = new DataInputStream(
                new ByteArrayInputStream(payload))) {

            if (input.readInt() != GLOBAL_MAGIC) {
                throw new IOException("Invalid global checkpoint header");
            }

            long checkpointId = input.readLong();
            long lastEventId = input.readLong();

            if (checkpointId <= 0
                    || lastEventId < 0
                    || input.available() != 0) {
                throw new IOException("Invalid global checkpoint metadata");
            }

            return new GlobalCheckpoint(
                    checkpointId,
                    lastEventId
            );
        }
    }

    // ==================== ATOMIC STORAGE ====================

    private void writeAtomic(
            Path destination,
            byte[] payload
    ) throws IOException {

        CRC32 checksum = new CRC32();
        checksum.update(payload);

        Path temporary = Files.createTempFile(
                directory, "checkpoint-", ".tmp");

        try {

            try (FileOutputStream file =
                         new FileOutputStream(temporary.toFile());

                 DataOutputStream output =
                         new DataOutputStream(file)) {

                output.write(payload);
                output.writeLong(checksum.getValue());

                output.flush();

                // Synchronize file contents before committing.
                file.getFD().sync();
            }

            Files.move(
                    temporary,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
            );

        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    // ==================== INTEGRITY VALIDATION ====================

    private byte[] readVerified(Path path) throws IOException {

        byte[] contents = Files.readAllBytes(path);

        if (contents.length <= Long.BYTES) {
            throw new IOException(
                    "Incomplete checkpoint: " + path);
        }

        int payloadLength = contents.length - Long.BYTES;

        byte[] payload = new byte[payloadLength];

        long storedChecksum;

        try (DataInputStream input = new DataInputStream(
                new ByteArrayInputStream(contents))) {

            input.readFully(payload);
            storedChecksum = input.readLong();
        }

        CRC32 checksum = new CRC32();
        checksum.update(payload);

        if (checksum.getValue() != storedChecksum) {
            throw new IOException(
                    "Checkpoint checksum mismatch: " + path);
        }

        return payload;
    }
}
