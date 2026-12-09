
package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.file.Path;

public class Worker {

    private final String workerId;
    private final CheckpointStore store;

    private TemperatureState temperatureState =
            new TemperatureState();

    private long lastProcessedEventId = 0;

    public Worker(String workerId, CheckpointStore store) {
        this.workerId = workerId;
        this.store = store;
    }

    // ==================== STATE RESTORATION ====================

    private void restoreCheckpoint(long checkpointId)
            throws IOException {

        if (checkpointId == 0) {
            temperatureState = new TemperatureState();
            lastProcessedEventId = 0;

            System.out.println(workerId + " starting with empty state");
            return;
        }

        CheckpointStore.GlobalCheckpoint global =
                store.latestGlobal();

        if (global.checkpointId() != checkpointId) {
            throw new IOException(
                    "Requested checkpoint is not the latest committed checkpoint");
        }

        CheckpointStore.WorkerSnapshot snapshot =
                store.restoreWorker(workerId, checkpointId);

        if (snapshot.lastEventId() != global.lastEventId()) {
            throw new IOException("Restored offset mismatch");
        }

        temperatureState = snapshot.state();
        lastProcessedEventId = snapshot.lastEventId();

        System.out.println(
                workerId + " restored checkpoint " + checkpointId
                        + " | Last event: " + lastProcessedEventId
                        + " | State: " + temperatureState);
    }

    // ==================== EVENT PROCESSING ====================

    private void processEvent(String message) {

        String[] parts = message.split(":", 2);

        if (parts.length != 2) {
            throw new IllegalArgumentException(
                    "Invalid event: " + message);
        }

        long eventId = Long.parseLong(parts[0]);

        SensorReading reading =
                SensorReading.deserialize(parts[1]);

        if (reading.eventId() != eventId) {
            throw new IllegalArgumentException(
                    "Event ID mismatch");
        }

        if (eventId <= lastProcessedEventId) {
            System.out.println(
                    workerId + " skipping duplicate event " + eventId);
            return;
        }

        if (eventId != lastProcessedEventId + 1) {
            throw new IllegalStateException(
                    workerId + " detected missing event. Expected "
                            + (lastProcessedEventId + 1)
                            + ", received " + eventId);
        }

        temperatureState.process(reading);
        lastProcessedEventId = eventId;

        System.out.println(
                workerId + " processed event " + eventId
                        + " | Sensor: " + reading.sensorId()
                        + " | Temperature: " + reading.temperature()
                        + " C | State: " + temperatureState);
    }

    // ==================== CHECKPOINT CREATION ====================

    private long saveCheckpoint(long checkpointId)
            throws IOException {

        long bytes = store.saveWorker(
                workerId,
                checkpointId,
                lastProcessedEventId,
                temperatureState
        );

        System.out.println(
                workerId + " saved checkpoint " + checkpointId
                        + " | Offset: " + lastProcessedEventId
                        + " | Bytes: " + bytes
                        + " | State: " + temperatureState);

        return bytes;
    }

    // ==================== NETWORK UTILITIES ====================

    private static void send(
            PrintWriter writer,
            String message
    ) throws IOException {

        writer.println(message);

        if (writer.checkError()) {
            throw new IOException(
                    "Failed to send: " + message);
        }
    }

    // ==================== MAIN ====================

    public static void main(String[] args) throws Exception {

        if (args.length < 3 || args.length > 5) {

            System.out.println(
                    "Usage: Worker <id> <port> <nextPort|none> "
                            + "[restoreCheckpointId] [storageDirectory]");
            return;
        }

        String workerId = args[0];
        int listenPort = Integer.parseInt(args[1]);
        String nextPortArgument = args[2];

        long restoreCheckpointId =
                args.length >= 4
                        ? Long.parseLong(args[3])
                        : 0;

        Path storageDirectory =
                args.length >= 5
                        ? Path.of(args[4])
                        : Path.of("integrated-checkpoints");

        CheckpointStore store =
                new CheckpointStore(storageDirectory);

        Worker worker = new Worker(workerId, store);

        worker.restoreCheckpoint(restoreCheckpointId);

        try (
                ServerSocket server =
                        new ServerSocket(listenPort);

                Socket coordinatorSocket =
                        new Socket("localhost", 6060);

                PrintWriter coordinatorWriter =
                        new PrintWriter(
                                coordinatorSocket.getOutputStream(), true);

                BufferedReader coordinatorReader =
                        new BufferedReader(
                                new InputStreamReader(
                                        coordinatorSocket.getInputStream()))
        ) {

            coordinatorSocket.setTcpNoDelay(true);

            send(coordinatorWriter, "HELLO " + workerId);

            // Exit if the coordinator disconnects.
            Thread monitor = new Thread(() -> {

                try {
                    while (coordinatorReader.readLine() != null) {
                        // Workers receive barriers through the pipeline.
                    }
                } catch (IOException ignored) {
                }

                System.out.println(
                        workerId + ": Coordinator disconnected.");

                System.exit(1);
            });

            monitor.setDaemon(true);
            monitor.start();

            Socket downstreamSocket = null;
            PrintWriter downstreamWriter = null;

            try {

                if (!nextPortArgument.equalsIgnoreCase("none")) {

                    int nextPort =
                            Integer.parseInt(nextPortArgument);

                    downstreamSocket =
                            new Socket("localhost", nextPort);

                    downstreamSocket.setTcpNoDelay(true);

                    downstreamWriter =
                            new PrintWriter(
                                    downstreamSocket.getOutputStream(),
                                    true);

                    System.out.println(
                            workerId + " connected downstream on "
                                    + nextPort);
                }

                send(coordinatorWriter,
                        "READY " + worker.lastProcessedEventId);

                System.out.println(
                        workerId + " listening on port " + listenPort);

                try (
                        Socket upstreamSocket = server.accept();

                        BufferedReader upstreamReader =
                                new BufferedReader(
                                        new InputStreamReader(
                                                upstreamSocket.getInputStream()))
                ) {

                    System.out.println(
                            workerId + ": Upstream connected!");

                    String line;

                    while ((line = upstreamReader.readLine()) != null) {

                        if (line.startsWith("DATA ")) {

                            worker.processEvent(line.substring(5));

                            if (downstreamWriter != null) {
                                send(downstreamWriter, line);
                            } else {

                                // End-to-end processing acknowledgment.
                                send(coordinatorWriter,
                                        "PROGRESS "
                                                + worker.lastProcessedEventId);
                            }

                        } else if (line.startsWith("BARRIER ")) {

                            long checkpointId =
                                    Long.parseLong(line.substring(8));

                            System.out.println(
                                    workerId + " received barrier "
                                            + checkpointId);

                            long bytes =
                                    worker.saveCheckpoint(checkpointId);

                            // Persist local state before forwarding.
                            if (downstreamWriter != null) {
                                send(downstreamWriter, line);
                            }

                            send(coordinatorWriter,
                                    "ACK " + checkpointId
                                            + " " + worker.lastProcessedEventId
                                            + " " + bytes);

                        } else if (line.equals("END")) {

                            if (downstreamWriter != null) {
                                send(downstreamWriter, line);
                            }

                            send(coordinatorWriter,
                                    "FINAL " + worker.lastProcessedEventId
                                            + " "
                                            + worker.temperatureState.serialize());

                            System.out.println(
                                    workerId + " final state: "
                                            + worker.temperatureState);

                            // Remain connected until the coordinator
                            // completes verification and shuts down.

                        } else {

                            throw new IOException(
                                    "Unknown pipeline message: " + line);
                        }
                    }

                    throw new EOFException(
                            workerId + ": Upstream disconnected");
                }

            } finally {

                if (downstreamSocket != null) {
                    downstreamSocket.close();
                }
            }
        }
    }
}
