package com.example.scheduler.shared;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class IdsTest {

    @Test
    void hasVersion7AndRfcVariant() {
        UUID id = Ids.uuidV7();
        assertThat(id.version()).isEqualTo(7);
        assertThat(id.variant()).isEqualTo(2);
    }

    @Test
    void sortsByTimestamp() {
        UUID earlier = Ids.uuidV7(1_000L, -1L, -1L);
        UUID later = Ids.uuidV7(1_001L, 0L, 0L);
        assertThat(earlier.toString()).isLessThan(later.toString());
    }
}
