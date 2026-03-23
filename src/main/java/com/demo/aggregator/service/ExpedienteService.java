package com.demo.aggregator.service;

import com.demo.aggregator.model.AggregatedResponse;
import com.demo.aggregator.model.ExpedienteResult;
import com.demo.aggregator.model.InstitucionProps;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Servicio principal del agregador de expedientes.
 *
 * <h3>Fuente de configuración</h3>
 * <p>A diferencia de versiones anteriores donde los endpoints se leían de
 * {@code application.properties}, aquí se obtienen del {@link CatalogoCacheService},
 * que a su vez los carga desde PostgreSQL y los mantiene en Caffeine.
 *
 * <h3>Caffeine en la cadena reactiva — ¿es seguro?</h3>
 * <p>La llamada a {@link CatalogoCacheService#getInstitucionesActivas()} dentro
 * de {@link #consultar(String)} es <b>síncrona</b>, pero es completamente
 * <b>segura en un contexto reactivo/WebFlux</b> por las siguientes razones:
 *
 * <ol>
 *   <li><b>Solo es lectura en memoria</b>: Caffeine almacena los datos en un
 *       {@code ConcurrentHashMap}. La operación {@code getIfPresent} es O(1)
 *       y tarda nanosegundos, muy por debajo del umbral donde bloquear el
 *       event-loop se volvería problemático (típicamente > 10ms).</li>
 *   <li><b>No hay I/O</b>: la regla de oro en WebFlux es "no bloquees si hay
 *       I/O de red o disco". Una lectura de HashMap no realiza ningún I/O.</li>
 *   <li><b>Las actualizaciones del caché ocurren en otro hilo</b>: el refresco
 *       periódico de Caffeine corre en el {@code TaskScheduler} de Spring,
 *       no en el event-loop de Netty, por lo que no interfiere con las
 *       peticiones en curso.</li>
 * </ol>
 *
 * <p>Si en el futuro la fuente de configuración fuera una llamada de red
 * (otro microservicio, Vault, etc.), entonces sí se debería envolver en
 * {@code Mono.fromCallable(...).subscribeOn(Schedulers.boundedElastic())}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ExpedienteService {

    private final WebClient webClient;
    private final CatalogoCacheService catalogoCacheService;
    private final CircuitBreakerRegistry circuitBreakerRegistry;

    /**
     * Consulta el expediente para el RFC indicado realizando llamadas
     * paralelas a todas las instituciones activas del catálogo.
     *
     * <p>El catálogo se obtiene de Caffeine (en memoria) antes de construir
     * la cadena reactiva. Ver comentario de clase para justificación de
     * seguridad en WebFlux.
     *
     * @param rfc identificador del expediente a consultar
     * @return Mono con la respuesta agregada de todas las instituciones
     */
    public Mono<AggregatedResponse> consultar(String rfc) {
        // Lectura síncrona de Caffeine: O(1), nanosegundos, sin I/O.
        // Segura antes de iniciar la cadena reactiva (ver Javadoc de clase).
        List<InstitucionProps> instituciones = catalogoCacheService.getInstitucionesActivas();

        log.info("[rfc={}] Iniciando consulta paralela a {} institucion(es)", rfc, instituciones.size());

        return Flux.fromIterable(instituciones)
                .flatMap(inst -> callEndpoint(inst, rfc))
                .collectMap(ExpedienteResult::getEndpoint)
                .map(resultados -> {
                    String globalStatus = calcularEstadoGlobal(resultados);
                    log.info("[rfc={}] globalStatus={}", rfc, globalStatus);
                    return new AggregatedResponse(globalStatus, resultados);
                });
    }

    /**
     * Ejecuta la llamada HTTP a una institución individual de forma no-bloqueante.
     *
     * <p>Incluye:
     * <ul>
     *   <li>Cabecera {@code X-Api-Key} con la credencial de la institución.</li>
     *   <li>Timeout configurable por institución ({@code timeoutSeconds}).</li>
     *   <li>Circuit Breaker propio por institución (usando {@code clave} como nombre).</li>
     * </ul>
     *
     * <p>Nunca emite {@code onError}: los fallos se convierten en
     * {@link ExpedienteResult} con el status correspondiente para no
     * interrumpir la agregación paralela de los demás endpoints.
     *
     * @param institucion datos de la institución obtenidos del catálogo
     * @param rfc         identificador del expediente (para logs)
     * @return Mono con el resultado individual (nunca vacío ni con error)
     */
    private Mono<ExpedienteResult> callEndpoint(InstitucionProps institucion, String rfc) {
        String clave = institucion.getClave();
        CircuitBreaker cb = circuitBreakerRegistry.circuitBreaker(clave);

        return webClient.get()
                .uri(institucion.getEndpoint())
                // La API Key se envía como cabecera estándar; cada institución puede tener la suya
                .header("X-Api-Key", institucion.getApiKey())
                .retrieve()
                .bodyToMono(String.class)
                .timeout(Duration.ofSeconds(institucion.getTimeoutSeconds()))
                .transformDeferred(CircuitBreakerOperator.of(cb))
                .map(body -> {
                    log.info("[rfc={}][{}] SUCCESS", rfc, clave);
                    return new ExpedienteResult(ExpedienteResult.SUCCESS, body, clave);
                })
                .onErrorResume(CallNotPermittedException.class, ex -> {
                    log.warn("[rfc={}][{}] CIRCUIT_OPEN", rfc, clave);
                    return Mono.just(new ExpedienteResult(
                            ExpedienteResult.CIRCUIT_OPEN,
                            "Circuito abierto para " + clave + ": " + ex.getMessage(),
                            clave));
                })
                .onErrorResume(java.util.concurrent.TimeoutException.class, ex -> {
                    log.warn("[rfc={}][{}] TIMEOUT despues de {}s", rfc, clave, institucion.getTimeoutSeconds());
                    return Mono.just(new ExpedienteResult(
                            ExpedienteResult.TIMEOUT,
                            "El endpoint " + clave + " no respondio en " + institucion.getTimeoutSeconds() + "s",
                            clave));
                })
                .onErrorResume(ex -> {
                    log.error("[rfc={}][{}] ERROR: {}", rfc, clave, ex.getMessage());
                    return Mono.just(new ExpedienteResult(
                            ExpedienteResult.ERROR,
                            "Error en " + clave + ": " + ex.getMessage(),
                            clave));
                });
    }

    /**
     * Calcula el estado global de la respuesta agregada.
     *
     * @return {@code "COMPLETE"} si ningún endpoint tuvo TIMEOUT o CIRCUIT_OPEN;
     *         {@code "PARTIAL"} si al menos uno falló o tiene el circuito abierto
     */
    private String calcularEstadoGlobal(Map<String, ExpedienteResult> resultados) {
        boolean hayPendiente = resultados.values().stream()
                .anyMatch(r -> ExpedienteResult.TIMEOUT.equals(r.getStatus()) ||
                               ExpedienteResult.CIRCUIT_OPEN.equals(r.getStatus()));
        return hayPendiente ? "PARTIAL" : "COMPLETE";
    }
}
