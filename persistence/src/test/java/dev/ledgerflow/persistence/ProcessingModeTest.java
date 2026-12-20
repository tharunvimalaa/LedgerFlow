package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/** Stage 2C.1: the processing-mode table of {@link ProcessingMode}. */
class ProcessingModeTest {

    @Test
    void onlyAsynchronousWithoutTheOutboxIsRefused() {
        assertThatCode(() -> ProcessingMode.requireCompatible(ProcessingMode.SYNCHRONOUS, NotificationMode.NONE))
                .doesNotThrowAnyException();
        assertThatCode(() -> ProcessingMode.requireCompatible(ProcessingMode.SYNCHRONOUS, NotificationMode.OUTBOX))
                .doesNotThrowAnyException();
        assertThatCode(() -> ProcessingMode.requireCompatible(ProcessingMode.ASYNCHRONOUS, NotificationMode.OUTBOX))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> ProcessingMode.requireCompatible(ProcessingMode.ASYNCHRONOUS, NotificationMode.NONE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ledgerflow.notifications.mode=outbox");
    }

    @Test
    void parsingIsStrict() {
        assertThat(ProcessingMode.parse("synchronous")).isEqualTo(ProcessingMode.SYNCHRONOUS);
        assertThat(ProcessingMode.parse(" Asynchronous ")).isEqualTo(ProcessingMode.ASYNCHRONOUS);
        for (String bad : new String[]{"", "async", "sync", "none", "outbox", "asynchronous-ish"}) {
            assertThatThrownBy(() -> ProcessingMode.parse(bad)).as(bad).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("synchronous or asynchronous");
        }
        assertThatThrownBy(() -> ProcessingMode.parse(null)).isInstanceOf(NullPointerException.class);
    }
}
