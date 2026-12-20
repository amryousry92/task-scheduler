package com.example.scheduler.execution.domain;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.handler.SafeMessage;
import org.junit.jupiter.api.Test;

class ErrorInfoTest {

    static class PayloadException extends RuntimeException implements SafeMessage {
        PayloadException() {
            super("card=4111111111111111");
        }

        @Override
        public String safeMessage() {
            return "payment rejected";
        }
    }

    @Test
    void usesRootCauseAndMentionsWrapper() {
        var info = ErrorInfo.from(new IllegalStateException("outer", new java.io.IOException("disk full")));
        assertThat(info.type()).isEqualTo("java.io.IOException");
        assertThat(info.message()).isEqualTo("disk full");
        assertThat(info.detail()).startsWith("java.io.IOException: disk full").contains("Wrapped by: java.lang.IllegalStateException");
    }

    @Test
    void safeMessageReplacesMessageEverywhere() {
        var info = ErrorInfo.from(new PayloadException());
        assertThat(info.message()).isEqualTo("payment rejected");
        assertThat(info.detail()).doesNotContain("4111");
    }

    @Test
    void truncatesInsteadOfRejecting() {
        var info = new ErrorInfo("t".repeat(1_000), "m".repeat(10_000), "d".repeat(100_000));
        assertThat(info.type()).hasSize(ErrorInfo.MAX_TYPE).endsWith("...");
        assertThat(info.message()).hasSize(ErrorInfo.MAX_MESSAGE);
        assertThat(info.detail()).hasSize(ErrorInfo.MAX_DETAIL);
    }

    @Test
    void nullsAreKept() {
        var info = ErrorInfo.of("LeaseExpired", null);
        assertThat(info.message()).isNull();
        assertThat(info.detail()).isNull();
    }
}
