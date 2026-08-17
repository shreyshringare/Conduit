package dev.conduit.merchantrisk.api;

public record TransactionRequest(
        String merchantId,
        String deviceId,
        double amount,
        String cardCountry,
        int hourOfDay,
        int merchantAgeDays,
        String cardBin,
        boolean isInternational
) {
    public TransactionRequest {
        if (merchantId == null || merchantId.isBlank())
            throw new IllegalArgumentException("merchantId must not be blank");
        if (deviceId == null || deviceId.isBlank())
            throw new IllegalArgumentException("deviceId must not be blank");
        if (amount < 0)
            throw new IllegalArgumentException("amount must be >= 0");
    }

    /** Convert to a flat context map for rule evaluation. */
    public TransactionContext toContext() {
        return TransactionContext.builder()
            .field("merchant_id", merchantId)
            .field("device_id", deviceId)
            .field("amount", amount)
            .field("card_country", cardCountry)
            .field("hour_of_day", (double) hourOfDay)
            .field("merchant_age_days", (double) merchantAgeDays)
            .field("card_bin", cardBin)
            .field("is_international", isInternational)
            .build();
    }
}
