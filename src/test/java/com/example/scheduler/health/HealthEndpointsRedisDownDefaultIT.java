package com.example.scheduler.health;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.support.Http;
import com.example.scheduler.support.PostgresTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Redis unreachable with the default readiness: nothing uses Redis yet, so the instance stays ready. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
// Closed after the class so its worker pool and reaper don't touch other test classes' rows.
@DirtiesContext
class HealthEndpointsRedisDownDefaultIT {

    @DynamicPropertySource
    static void dependencies(DynamicPropertyRegistry registry) {
        var postgres = PostgresTestSupport.container();
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        int closedPort = Http.unusedPort();
        registry.add("spring.data.redis.host", () -> "localhost");
        registry.add("spring.data.redis.port", () -> closedPort);
    }

    @LocalServerPort
    int port;

    @Test
    void readinessStaysUpWhenRedisIsDown() {
        var ready = Http.get("http://localhost:" + port + "/readyz");
        assertThat(ready.statusCode()).isEqualTo(200);
        assertThat(ready.body()).doesNotContain("redis");
    }
}
