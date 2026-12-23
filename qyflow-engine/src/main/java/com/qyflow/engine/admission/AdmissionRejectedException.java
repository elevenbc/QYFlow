package com.qyflow.engine.admission;

public class AdmissionRejectedException extends RuntimeException {
    public static final String ERROR_CODE = "ADMISSION_REJECTED";

    public enum Reason { POOL_EXHAUSTED, TENANT_EXHAUSTED, WAIT_TIMEOUT, REDIS_UNAVAILABLE }

    private final Reason reason;

    public AdmissionRejectedException(Reason reason) {
        super("Model admission rejected: " + reason);
        this.reason = reason;
    }

    public Reason reason() { return reason; }
}
