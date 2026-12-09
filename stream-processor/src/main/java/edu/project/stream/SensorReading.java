package edu.project.stream;

public record SensorReading(
        int eventId,
        String sensorId,
        double temperature,
        long timestamp
) {

    public static final double HIGH_TEMP_THRESHOLD = 40.0;

    public boolean isHighTemperature() {
        return temperature > HIGH_TEMP_THRESHOLD;
    }

    public String serialize() {
        return eventId + "," + sensorId + ","
                + temperature + "," + timestamp;
    }

    public static SensorReading deserialize(String data) {
        String[] parts = data.split(",");

        if (parts.length != 4) {
            throw new IllegalArgumentException(
                    "Invalid sensor reading: " + data
            );
        }

        return new SensorReading(
                Integer.parseInt(parts[0]),
                parts[1],
                Double.parseDouble(parts[2]),
                Long.parseLong(parts[3])
        );
    }
}