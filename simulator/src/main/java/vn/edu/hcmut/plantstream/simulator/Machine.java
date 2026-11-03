package vn.edu.hcmut.plantstream.simulator;

import java.util.Random;

/**
 * One machine: RUN/STOP state, cumulative bottle counter and the four sensor signals of the current second.
 *
 * <p>Generators only read it; the plant changes it once per tick. Signal means and standard deviations match
 * {@code tools/SampleProducer} so BR3 baselines and the demo numbers stay comparable.
 */
public final class Machine {
  public static final String RUN = "RUN";
  public static final String STOP = "STOP";

  // RUN mean, STOP mean, standard deviation, decimals
  private static final double[] VIBRATION = {0.45, 0.05, 0.03, 4};
  private static final double[] TEMP = {55, 35, 1.5, 2};
  private static final double[] PRESSURE = {3.2, 0.0, 0.1, 3};
  private static final double[] CURRENT = {12, 0.5, 0.6, 2};

  private final String id;
  private final String line;
  private final String type;
  private boolean running = true;
  private int repairLeft;
  private long bottleCount;
  private double vibration;
  private double temp;
  private double pressure;
  private double current;

  Machine(String line, String type) {
    this.id = line + "-" + type;
    this.line = line;
    this.type = type;
  }

  public String id() {
    return id;
  }

  public String line() {
    return line;
  }

  /** MIXER, FILLER, CAPPER or LABELER. */
  public String type() {
    return type;
  }

  public boolean running() {
    return running;
  }

  public String state() {
    return running ? RUN : STOP;
  }

  /** Bottles this machine has handled since the counter was installed; never decreases. */
  public long bottleCount() {
    return bottleCount;
  }

  public double vibration() {
    return vibration;
  }

  public double temp() {
    return temp;
  }

  public double pressure() {
    return pressure;
  }

  public double current() {
    return current;
  }

  /** A forced stop wins; otherwise a random failure is repaired after its draw, then a new failure may start. */
  void stepState(boolean forcedStop, Scenario.PlantConfig config, Random random) {
    if (forcedStop) {
      running = false;
      repairLeft = 0;
      return;
    }
    if (repairLeft > 0) {
      repairLeft--;
      running = repairLeft == 0;
      return;
    }
    running = true;
    if (config.randomStops && random.nextDouble() * config.mtbfSeconds < 1.0) {
      running = false;
      double repair = -config.mttrSeconds * Math.log(1.0 - random.nextDouble());
      repairLeft = (int) Math.max(5, Math.round(repair));
    }
  }

  void addBottles(long bottles) {
    bottleCount += bottles;
  }

  void restoreCounter(long count) {
    bottleCount = count;
  }

  /**
   * Sets this second's signals. {@code drift} is the degradation level (0 = healthy) and the shifts move the
   * running values, for example a low filler pressure. A running machine replays {@code seed} (vibration, temp,
   * pressure, current from the seed profile, noise included) when given, else draws around the constant means.
   */
  void updateSignals(double drift, double[] shift, double[] seed, Random random) {
    if (running && seed != null) {
      vibration = round(VIBRATION, seed[0] * (1 + drift) + shift[0]);
      temp = round(TEMP, seed[1] + 10 * drift + shift[1]);
      pressure = round(PRESSURE, seed[2] + shift[2]);
      current = round(CURRENT, seed[3] * (1 + drift / 2) + shift[3]);
      return;
    }
    vibration = draw(VIBRATION, running ? VIBRATION[0] * (1 + drift) + shift[0] : VIBRATION[1], random);
    temp = draw(TEMP, running ? TEMP[0] + 10 * drift + shift[1] : TEMP[1], random);
    pressure = draw(PRESSURE, running ? PRESSURE[0] + shift[2] : PRESSURE[1], random);
    current = draw(CURRENT, running ? CURRENT[0] * (1 + drift / 2) + shift[3] : CURRENT[1], random);
  }

  private static double draw(double[] signal, double mean, Random random) {
    return round(signal, mean + signal[2] * random.nextGaussian());
  }

  private static double round(double[] signal, double value) {
    double scale = Math.pow(10, signal[3]);
    return Math.round(Math.max(0.0, value) * scale) / scale;
  }
}
