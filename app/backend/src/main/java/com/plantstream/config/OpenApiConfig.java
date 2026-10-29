package com.plantstream.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class OpenApiConfig {

    @Bean
    public OpenAPI plantStreamOpenApi() {
        return new OpenAPI().info(new Info()
                .title("Plant Stream API")
                .version("v1")
                .description("Read-only stored results for BR1-BR8. Solution A reads plant; B reads plant_b. Mock responses are explicitly labelled."));
    }
}
