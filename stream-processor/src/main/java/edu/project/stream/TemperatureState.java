package edu.project.stream;

import java.util.Locale;

public class TemperatureState implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private long count = 0;
    private double sum = 0.0;
    private double min = Double.POSITIVE_INFINITY;
    private double max = Double.NEGATIVE_INFINITY;
    private long highTemperatureCount = 0;

    public void process(SensorReading reading) {
        double temperature = reading.temperature();

        count++;
        sum += temperature;

        min = Math.min(min, temperature);
        max = Math.max(max, temperature);

        if (reading.isHighTemperature()) {
            highTemperatureCount++;
        }
    }

    public long getCount() {
        return count;
    }

    public double getAverage() {
        return count == 0 ? 0.0 : sum / count;
    }

    public double getMin() {
        return count == 0 ? 0.0 : min;
    }

    public double getMax() {
        return count == 0 ? 0.0 : max;
    }

    public long getHighTemperatureCount() {
        return highTemperatureCount;
    }

    public String serialize() {
        return count + "," + sum + "," + min + ","
                + max + "," + highTemperatureCount;
    }

    public static TemperatureState deserialize(String data) {
        String[] parts = data.split(",");

        if (parts.length != 5) {
            throw new IllegalArgumentException(
                    "Invalid temperature state: " + data
            );
        }

        TemperatureState state = new TemperatureState();

        state.count = Long.parseLong(parts[0]);
        state.sum = Double.parseDouble(parts[1]);
        state.min = Double.parseDouble(parts[2]);
        state.max = Double.parseDouble(parts[3]);
        state.highTemperatureCount = Long.parseLong(parts[4]);

        return state;
    }

    @Override
    public String toString() {
        return String.format(
                Locale.ROOT,
                "count=%d, avg=%.2f C, min=%.2f C, "
                        + "max=%.2f C, highTempCount=%d",
                count,
                getAverage(),
                getMin(),
                getMax(),
                highTemperatureCount
        );
    }
}
