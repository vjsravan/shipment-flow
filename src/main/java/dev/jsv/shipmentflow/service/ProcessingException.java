package dev.jsv.shipmentflow.service;

/**
 * A failure while processing an event.
 *
 * <p>The retryable/non-retryable split is the single most important decision in a
 * consumer. A downstream timeout deserves another attempt; a payload that will never
 * parse does not. Collapsing the two means either retrying garbage four times or giving
 * up on a transient blip — both are common and both are avoidable.
 */
public class ProcessingException extends RuntimeException {

    public ProcessingException(String message) {
        super(message);
    }

    public ProcessingException(String message, Throwable cause) {
        super(message, cause);
    }

    /** Will fail identically on every attempt — goes straight to the DLT. */
    public static class NonRetryable extends ProcessingException {
        public NonRetryable(String message) {
            super(message);
        }
    }
}
