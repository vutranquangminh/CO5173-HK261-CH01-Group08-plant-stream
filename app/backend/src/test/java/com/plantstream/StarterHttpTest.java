package com.plantstream;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("dev")
@Import(StarterHttpTest.CorsProbeController.class)
class StarterHttpTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void givenRunningApplication_whenCheckingHealth_thenReturnsOnlyUpStatus() throws Exception {
        // Given: the application is running with the dev profile.
        var request = get("/actuator/health");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(content().json("{\"status\":\"UP\"}", true));
    }

    @Test
    void givenDevProfile_whenReadingOpenApi_thenReturnsApiTitleAndVersion() throws Exception {
        // Given: OpenAPI is enabled by the dev profile.
        var request = get("/v3/api-docs");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.info.title").value("Plant Stream API"))
                .andExpect(jsonPath("$.info.version").value("v1"));
    }

    @Test
    void givenDevProfile_whenOpeningSwaggerUi_thenServesHtml() throws Exception {
        // Given: Swagger UI is enabled by the dev profile.
        var request = get("/swagger-ui/index.html");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/html"));
    }

    @Test
    void givenAllowedDevOrigin_whenPreflightingGet_thenAllowsOriginWithoutCredentials() throws Exception {
        // Given: localhost:4200 is an allowed origin and GET is a read-only method.
        var request = options("/api/v1/cors-probe")
                .header("Origin", "http://localhost:4200")
                .header("Access-Control-Request-Method", "GET");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isOk())
                .andExpect(header().string("Access-Control-Allow-Origin", "http://localhost:4200"))
                .andExpect(header().doesNotExist("Access-Control-Allow-Credentials"));
    }

    @Test
    void givenUnlistedOrigin_whenPreflightingGet_thenReturns403WithoutAllowOriginHeader() throws Exception {
        // Given: the requesting origin is not in the CORS allowlist.
        var request = options("/api/v1/cors-probe")
                .header("Origin", "http://unlisted.example")
                .header("Access-Control-Request-Method", "GET");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isForbidden())
                .andExpect(header().doesNotExist("Access-Control-Allow-Origin"));
    }

    @Test
    void givenAllowedDevOrigin_whenPreflightingPost_thenReturns403() throws Exception {
        // Given: the dev origin is allowed but write methods are not.
        var request = options("/api/v1/cors-probe")
                .header("Origin", "http://localhost:4200")
                .header("Access-Control-Request-Method", "POST");

        // When
        var response = mvc.perform(request);

        // Then
        response.andExpect(status().isForbidden());
    }

    // A test-only route exercises CORS without inventing a production BR endpoint.
    @RestController
    static class CorsProbeController {
        @GetMapping("/api/v1/cors-probe")
        String probe() {
            return "probe";
        }
    }
}
