package edu.project.stream;

public final class SensorDataGenerator {

    private static final double[] TEMPERATURES = {
        24.5, 28.2, 35.8,
        25.1, 29.4, 42.3,
        26.0, 31.5, 45.2,
        27.3, 33.8, 38.6
    };

    private static final String[] SENSORS = {
        "SENSOR-01",
        "SENSOR-02",
        "SENSOR-03"
    };

    private static final long BASE_TIMESTAMP =
            1796837956305L;

    private SensorDataGenerator() {
    }

    public static SensorReading generate(int eventId) {

        if (eventId < 1) {
            throw new IllegalArgumentException(
                    "Event ID must be positive");
        }

        int index = eventId - 1;

        return new SensorReading(
                eventId,
                SENSORS[index % SENSORS.length],
                TEMPERATURES[index % TEMPERATURES.length],
                BASE_TIMESTAMP + index * 1000L
        );
    }
}