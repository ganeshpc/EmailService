package com.company.emailservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/**
 * The static split of 50 emails/s and 20 connections. Integer division rounds down.
 */
class CapacityPlanTest {

    /**
     * Scenario: 4 instances, no overrides.
     * Expected: 12 emails per second and 5 connections. 50/4 and 20/4.
     */
    @Test
    void fourInstancesDeriveTwelveAndFive() {
        CapacityPlan plan = CapacityPlan.from(settings(4, null, null));

        assertThat(plan.derivedRate()).isEqualTo(12);
        assertThat(plan.ratePerSecond()).isEqualTo(12);
        assertThat(plan.derivedConnections()).isEqualTo(5);
        assertThat(plan.connections()).isEqualTo(5);
    }

    /**
     * Scenario: 3 instances, no overrides.
     * Expected: 16 emails per second and 6 connections. 50/3 and 20/3, rounded down.
     */
    @Test
    void threeInstancesDeriveSixteenAndSix() {
        CapacityPlan plan = CapacityPlan.from(settings(3, null, null));

        assertThat(plan.ratePerSecond()).isEqualTo(16);
        assertThat(plan.connections()).isEqualTo(6);
    }

    /**
     * Scenario: the operator sets an explicit rate and pool.
     * Expected: those values are used, and the derived numbers stay visible.
     */
    @Test
    void explicitOverridesReplaceOnlyTheEffectiveValues() {
        CapacityPlan plan = CapacityPlan.from(settings(4, 7, 3));

        assertThat(plan.derivedRate()).isEqualTo(12);
        assertThat(plan.derivedConnections()).isEqualTo(5);
        assertThat(plan.ratePerSecond()).isEqualTo(7);
        assertThat(plan.connections()).isEqualTo(3);
    }

    /**
     * Scenario: the instance count is outside 1 to 4.
     * Expected: startup is rejected.
     */
    @Test
    void instanceCountOutsideOneToFourIsRejected() {
        assertThatThrownBy(() -> CapacityPlan.from(settings(5, null, null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("1 to 4");
    }

    private static CapacitySettings settings(int instances, Integer rate, Integer connections) {
        CapacitySettings settings = new CapacitySettings();
        settings.setInstances(instances);
        settings.setTotalRatePerSecond(50);
        settings.setTotalConnections(20);
        settings.setRatePerSecond(rate);
        settings.setConnections(connections);
        return settings;
    }
}
