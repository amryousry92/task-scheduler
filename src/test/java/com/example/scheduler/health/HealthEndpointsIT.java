package com.example.scheduler.health;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.support.Http;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.RedisTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
// Closed after the class so its worker pool and reaper don't touch other test classes' rows.
@DirtiesContext
class HealthEndpointsIT {

    @DynamicPropertySource
    static void dependencies(DynamicPropertyRegistry registry) {
        var postgres = PostgresTestSupport.container();
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        var redis = RedisTestSupport.container();
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @LocalServerPort
    int port;

    @Test
    void livenessIsUp() {
        var response = Http.get("http://localhost:" + port + "/healthz");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":\"UP\"");
    }

    @Test
    void readinessChecksDatabaseButNotRedisByDefault() {
        var response = Http.get("http://localhost:" + port + "/readyz");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":\"UP\"").contains("\"db\"").contains("\"readinessState\"")
                .doesNotContain("\"redis\"");
    }

    @Test
    void healthProbesNeedNoApiKey() {
        assertThat(Http.get("http://localhost:" + port + "/jobs/00000000-0000-0000-0000-000000000000").statusCode())
                .isEqualTo(401);
        assertThat(Http.get("http://localhost:" + port + "/healthz").statusCode()).isEqualTo(200);
    }

    @Test
    void actuatorIsNotOnThePublicPort() {
        assertThat(Http.get("http://localhost:" + port + "/actuator/prometheus").statusCode()).isIn(401, 404);
    }
}
