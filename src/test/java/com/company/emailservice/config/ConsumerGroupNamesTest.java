package com.company.emailservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Group ids are the prefix plus a listener suffix. The prefix is the only setting.
 */
class ConsumerGroupNamesTest {

    /**
     * Scenario: the default prefix.
     * Expected: normal, retry and high are three different groups under that prefix.
     */
    @Test
    void suffixIsAppendedToThePrefix() {
        ConsumerGroupNames names = new ConsumerGroupNames("email-service");

        assertThat(names.normal()).isEqualTo("email-service-normal");
        assertThat(names.retry()).isEqualTo("email-service-retry");
        assertThat(names.high()).isEqualTo("email-service-high");
        assertThat(names.normal()).isNotEqualTo(names.retry());
    }
}
