package com.demo.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Punto de entrada de la aplicación.
 *
 * <p>{@code @EnableScheduling} activa el soporte de Spring para tareas
 * programadas ({@code @Scheduled}), necesario para el refresco periódico
 * del catálogo de instituciones desde PostgreSQL.
 */
@SpringBootApplication
@EnableScheduling
public class AsyncDemoWebfluxCaffeineApplication {
    public static void main(String[] args) {
        SpringApplication.run(AsyncDemoWebfluxCaffeineApplication.class, args);
    }
}
