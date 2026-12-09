
package edu.project.stream;

import java.io.*;
import java.net.*;

public class Source {

    private final PrintWriter pipelineWriter;
    private final PrintWriter coordinatorWriter;

    private final int totalEvents;
    private final long delayMs;

    private int lastSentEventId;

    public Source(
            PrintWriter pipelineWriter,
            PrintWriter coordinatorWriter,
            int totalEvents,
            long delayMs,
            int restoredOffset
    ) {
        this.pipelineWriter = pipelineWriter;
        this.coordinatorWriter = coordinatorWriter;
        this.totalEvents = totalEvents;
        this.delayMs = delayMs;
        this.lastSentEventId = restoredOffset;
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

    // ==================== EVENT TRANSMISSION ====================

    private void sendUntil(int targetEventId)
            throws IOException, InterruptedException {

        if (targetEventId < lastSentEventId
                || targetEventId > totalEvents) {

            throw new IllegalArgumentException(
                    "Invalid target event: " + targetEventId);
        }

        while (lastSentEventId < targetEventId) {

            int eventId = lastSentEventId + 1;

            SensorReading reading =
                    SensorDataGenerator.generate(eventId);

            send(
                    pipelineWriter,
                    "DATA " + eventId + ":"
                            + reading.serialize()
            );

            lastSentEventId = eventId;

            System.out.println(
                    "Source sent event " + eventId
                            + " | Sensor: " + reading.sensorId()
                            + " | Temperature: "
                            + reading.temperature() + " C");

            if (delayMs > 0) {
                Thread.sleep(delayMs);
            }
        }

        send(
                coordinatorWriter,
                "SENT " + lastSentEventId
        );
    }

    // ==================== CHECKPOINT BARRIER ====================

    private void injectBarrier(long checkpointId)
            throws IOException {

        if (checkpointId <= 0) {
            throw new IllegalArgumentException(
                    "Invalid checkpoint ID");
        }

        send(
                pipelineWriter,
                "BARRIER " + checkpointId
        );

        System.out.println(
                "Source injected barrier " + checkpointId
                        + " | Offset: " + lastSentEventId);

        send(
                coordinatorWriter,
                "BARRIER_SENT " + checkpointId
                        + " " + lastSentEventId
        );
    }

    // ==================== COMMAND HANDLING ====================

    private void handleCommands(BufferedReader reader)
            throws Exception {

        String message;

        while ((message = reader.readLine()) != null) {

            if (message.startsWith("SEND ")) {

                int targetEventId =
                        Integer.parseInt(message.substring(5));

                sendUntil(targetEventId);

            } else if (message.startsWith("CHECKPOINT ")) {

                long checkpointId =
                        Long.parseLong(message.substring(11));

                injectBarrier(checkpointId);

            } else if (message.equals("END")) {

                if (lastSentEventId != totalEvents) {
                    throw new IllegalStateException(
                            "Cannot finish before sending all readings");
                }

                send(pipelineWriter, "END");

                System.out.println(
                        "Source completed all "
                                + totalEvents + " readings");

            } else if (message.equals("STOP")) {

                System.out.println(
                        "Source shutting down gracefully");

                return;

            } else {

                throw new IOException(
                        "Unknown coordinator command: " + message);
            }
        }

        throw new EOFException(
                "Coordinator disconnected");
    }

    // ==================== MAIN ====================

    public static void main(String[] args) throws Exception {

        if (args.length > 3) {
            System.out.println(
                    "Usage: Source [totalEvents] "
                            + "[delayMs] [restoredOffset]");
            return;
        }

        int totalEvents =
                args.length >= 1
                        ? Integer.parseInt(args[0])
                        : 60;

        long delayMs =
                args.length >= 2
                        ? Long.parseLong(args[1])
                        : 0;

        int restoredOffset =
                args.length >= 3
                        ? Integer.parseInt(args[2])
                        : 0;

        if (totalEvents <= 0
                || delayMs < 0
                || restoredOffset < 0
                || restoredOffset > totalEvents) {

            throw new IllegalArgumentException(
                    "Invalid source configuration");
        }

        try (
                Socket coordinatorSocket =
                        new Socket("localhost", 6060);

                Socket workerSocket =
                        new Socket("localhost", 5050);

                PrintWriter coordinatorWriter =
                        new PrintWriter(
                                coordinatorSocket.getOutputStream(),
                                true);

                BufferedReader coordinatorReader =
                        new BufferedReader(
                                new InputStreamReader(
                                        coordinatorSocket.getInputStream()));

                PrintWriter pipelineWriter =
                        new PrintWriter(
                                workerSocket.getOutputStream(),
                                true)
        ) {

            coordinatorSocket.setTcpNoDelay(true);
            workerSocket.setTcpNoDelay(true);

            Source source = new Source(
                    pipelineWriter,
                    coordinatorWriter,
                    totalEvents,
                    delayMs,
                    restoredOffset
            );

            send(coordinatorWriter, "HELLO Source");

            send(
                    coordinatorWriter,
                    "READY " + restoredOffset
            );

            System.out.println(
                    "Source connected to Coordinator and Worker-1");

            System.out.println(
                    "Total readings: " + totalEvents);

            System.out.println(
                    "Source delay: " + delayMs + " ms");

            System.out.println(
                    "Starting offset: " + restoredOffset);

            source.handleCommands(coordinatorReader);
        }
    }
}
