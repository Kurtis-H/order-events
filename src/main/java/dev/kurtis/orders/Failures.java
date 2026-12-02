package dev.kurtis.orders;

/** How a message can fail, which decides whether it's retried or dead-lettered at once. */
public final class Failures {

  private Failures() {}

  /** The message itself is bad (not JSON, or breaks the contract). Retrying can't help. */
  public static class Poison extends RuntimeException {
    public Poison(String message) {
      super(message);
    }
  }

  /** Something the message needs is briefly unavailable. Worth retrying. */
  public static class Transient extends RuntimeException {
    public Transient(String message) {
      super(message);
    }
  }
}
