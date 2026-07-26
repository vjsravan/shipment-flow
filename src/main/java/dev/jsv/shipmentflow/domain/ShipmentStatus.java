package dev.jsv.shipmentflow.domain;

/**
 * Lifecycle of a shipment through customs processing.
 *
 * <p>Modelled on real customs workflow: a shipment is accepted, screened against
 * regulatory rules, then either released or held pending documentation or duty. The
 * terminal states matter for the consumer — {@link #RELEASED} and {@link #REJECTED} are
 * final, everything else can still transition.
 */
public enum ShipmentStatus {
    RECEIVED,
    SCREENING,
    HELD,
    RELEASED,
    REJECTED;

    public boolean isTerminal() {
        return this == RELEASED || this == REJECTED;
    }
}
