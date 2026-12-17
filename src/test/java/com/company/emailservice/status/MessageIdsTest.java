package com.company.emailservice.status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.company.emailservice.config.EmailServiceProperties;
import org.junit.jupiter.api.Test;

/**
 * The Message-ID domain is fixed at startup. A bad value has to fail before
 * any email is sent.
 */
class MessageIdsTest {

    private static final String SHAPE =
            "<[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}@%s>";

    /**
     * Scenario: message-id-domain is blank.
     * Expected: the id uses the domain of the configured from address.
     */
    @Test
    void blankDomainUsesTheFromAddressDomain() {
        MessageIds ids = new MessageIds(new EmailServiceProperties());

        assertThat(ids.domain()).isEqualTo("companyname.com");
        assertThat(ids.generate()).matches(SHAPE.formatted("companyname.com"));
        assertThat(ids.generate()).isNotEqualTo(ids.generate());
    }

    /**
     * Scenario: the property names a hostname, including one taken from a
     * display-name from address when the property itself is blank.
     * Expected: that hostname is the part after {@code @}.
     */
    @Test
    void configuredDomainOverridesTheFromAddress() {
        EmailServiceProperties properties = new EmailServiceProperties();
        properties.smtp.messageIdDomain = "mail.example.com";

        assertThat(new MessageIds(properties).domain()).isEqualTo("mail.example.com");

        properties.smtp.messageIdDomain = "  ";
        properties.smtp.fromAddress = "Notifications <notify@mail.example.com>";
        assertThat(new MessageIds(properties).domain()).isEqualTo("mail.example.com");
    }

    /**
     * Scenario: the domain is not a hostname, or the from address has none.
     * Expected: construction throws, which is what aborts startup.
     */
    @Test
    void implausibleDomainFailsFast() {
        EmailServiceProperties spaced = new EmailServiceProperties();
        spaced.smtp.messageIdDomain = "not a host";
        EmailServiceProperties underscored = new EmailServiceProperties();
        underscored.smtp.messageIdDomain = "bad_host.com";
        EmailServiceProperties trailingDot = new EmailServiceProperties();
        trailingDot.smtp.messageIdDomain = "example.com.";
        EmailServiceProperties leadingHyphen = new EmailServiceProperties();
        leadingHyphen.smtp.messageIdDomain = "-bad.com";
        EmailServiceProperties noDomain = new EmailServiceProperties();
        noDomain.smtp.fromAddress = "not-an-address";

        assertThatThrownBy(() -> new MessageIds(spaced)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new MessageIds(underscored)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new MessageIds(trailingDot)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new MessageIds(leadingHyphen)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new MessageIds(noDomain))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("from-address");
    }
}
