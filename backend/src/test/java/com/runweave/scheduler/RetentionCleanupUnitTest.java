package com.runweave.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetentionCleanupUnitTest {

    @Test
    void retentionPropertiesRejectZeroOrNegativeDurations() {
        RetentionProperties zeroOutbox = new RetentionProperties(
                Duration.ZERO, Duration.ofDays(30), Duration.ofDays(7), 100, 5, 300_000L
        );
        assertThat(zeroOutbox.isPublishedOutboxRetentionPositive()).isFalse();
        assertThatThrownBy(zeroOutbox::effectivePublishedOutboxRetention)
                .isInstanceOf(IllegalStateException.class);

        RetentionProperties negativeJobLogs = new RetentionProperties(
                Duration.ofDays(7), Duration.ofMinutes(-1), Duration.ofDays(7), 100, 5, 300_000L
        );
        assertThat(negativeJobLogs.isJobLogRetentionPositive()).isFalse();
        assertThatThrownBy(negativeJobLogs::effectiveJobLogRetention)
                .isInstanceOf(IllegalStateException.class);

        RetentionProperties zeroRefresh = new RetentionProperties(
                Duration.ofDays(7), Duration.ofDays(30), Duration.ZERO, 100, 5, 300_000L
        );
        assertThat(zeroRefresh.isExpiredRefreshTokenRetentionPositive()).isFalse();
        assertThatThrownBy(zeroRefresh::effectiveExpiredRefreshTokenRetention)
                .isInstanceOf(IllegalStateException.class);
    }
}
