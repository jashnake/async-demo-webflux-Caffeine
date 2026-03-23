package com.demo.aggregator.service;

import com.demo.aggregator.model.InstitucionProps;
import com.demo.aggregator.repository.CatalogoRepository;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Servicio que gestiona el catálogo de instituciones en memoria usando Caffeine.
 *
 * <h3>Ciclo de vida del caché</h3>
 * <pre>
 *   Arranque (@PostConstruct)
 *       └─► Carga desde PostgreSQL
 *               ├─ OK      → instituciones en Caffeine ✓ (app arranca)
 *               └─ ERROR   → excepción propagada → app NO arranca ✗
 *
 *   Cada 5 minutos (@Scheduled)
 *       └─► Intenta recargar desde PostgreSQL
 *               ├─ OK      → actualiza Caffeine con datos frescos
 *               └─ ERROR   → log warn, Caffeine conserva datos anteriores
 * </pre>
 *
 * <h3>Compatibilidad con WebFlux / Netty</h3>
 * <p>Las lecturas del caché ({@link #getInstitucionesActivas()}) son operaciones
 * <b>en memoria</b> que completan en nanosegundos. No realizan I/O de ningún tipo,
 * por lo que es <b>seguro invocarlas desde la cadena reactiva</b> de WebFlux sin
 * riesgo de bloquear el event-loop de Netty.
 *
 * <p>Las escrituras al caché (carga inicial y refrescos) ocurren en hilos del
 * {@code TaskScheduler} de Spring, completamente separados del event-loop.
 *
 * <h3>Diseño del caché Caffeine</h3>
 * <p>Se usa un {@link Cache} sin TTL de expiración automática. La renovación
 * de datos es responsabilidad del {@code @Scheduled}. Así, si PostgreSQL no
 * está disponible durante un refresco, los datos anteriores permanecen en
 * memoria indefinidamente hasta que el siguiente refresco tenga éxito.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CatalogoCacheService {

    /**
     * Clave única bajo la que se almacena la lista de instituciones en Caffeine.
     * Tener una sola entrada simplifica el modelo: el catálogo completo es una
     * unidad atómica que se reemplaza en cada refresco.
     */
    private static final String CACHE_KEY = "instituciones_activas";

    private final CatalogoRepository catalocoRepository;

    /**
     * Caché Caffeine sin expiración automática.
     *
     * <p>{@code maximumSize(1)}: solo almacenamos una entrada (el catálogo completo).
     * Caffeine gestiona internamente la concurrencia, por lo que las lecturas y
     * escrituras simultáneas son thread-safe.
     */
    private final Cache<String, List<InstitucionProps>> cache = Caffeine.newBuilder()
            .maximumSize(1)
            .build();

    // ──────────────────────────────────────────────────────────────────────
    // Arranque: carga obligatoria
    // ──────────────────────────────────────────────────────────────────────

    /**
     * Carga el catálogo al iniciar el contexto de Spring.
     *
     * <p>Si PostgreSQL no está disponible o la tabla está vacía se lanza una
     * excepción que impide que el contexto de Spring termine de arrancar.
     * Esto es intencional: no tiene sentido levantar el servicio si no se
     * conocen los endpoints a los que tiene que llamar.
     *
     * @throws IllegalStateException si el catálogo está vacío
     * @throws org.springframework.dao.DataAccessException si PostgreSQL no está disponible
     */
    @PostConstruct
    public void cargarAlInicio() {
        log.info("=== Carga inicial del catalogo de instituciones ===");
        List<InstitucionProps> instituciones = catalocoRepository.findAllActivas();

        if (instituciones.isEmpty()) {
            throw new IllegalStateException(
                    "El catalogo de instituciones esta vacio en PostgreSQL. " +
                    "Inserta al menos una institucion activa antes de arrancar la aplicacion.");
        }

        cache.put(CACHE_KEY, instituciones);
        log.info("Catalogo cargado exitosamente: {} instituciones activas", instituciones.size());
        instituciones.forEach(i ->
                log.info("  - [{}] {} -> {}", i.getClave(), i.getNombre(), i.getEndpoint()));
    }

    // ──────────────────────────────────────────────────────────────────────
    // Refresco periódico
    // ──────────────────────────────────────────────────────────────────────

    /**
     * Refresca el catálogo desde PostgreSQL cada 5 minutos.
     *
     * <p>{@code fixedDelay} garantiza que el siguiente refresco comienza
     * 5 minutos <em>después</em> de que el anterior terminó, evitando
     * solapamiento si la consulta tarda.
     *
     * <p>{@code initialDelay} de 5 minutos evita un refresco inmediatamente
     * tras el {@code @PostConstruct}: ya tenemos los datos frescos al arrancar.
     *
     * <p>Si la consulta a PostgreSQL falla, se captura la excepción y se
     * registra un aviso. El caché conserva los datos del último refresco
     * exitoso, permitiendo que el servicio siga operando en modo degradado.
     */
    @Scheduled(fixedDelayString = "PT5M", initialDelayString = "PT5M")
    public void refrescarCatalogo() {
        log.info("=== Refrescando catalogo de instituciones ===");
        try {
            List<InstitucionProps> instituciones = catalocoRepository.findAllActivas();
            cache.put(CACHE_KEY, instituciones);
            log.info("Catalogo refrescado: {} instituciones activas", instituciones.size());
        } catch (Exception ex) {
            log.warn("No se pudo refrescar el catalogo desde PostgreSQL. " +
                     "Se continua usando los datos en cache. Error: {}", ex.getMessage());
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    // Lectura (usada por ExpedienteService en la cadena reactiva)
    // ──────────────────────────────────────────────────────────────────────

    /**
     * Devuelve la lista de instituciones activas desde el caché Caffeine.
     *
     * <p><b>Seguridad en WebFlux</b>: esta operación es una lectura en memoria
     * de una estructura {@code ConcurrentHashMap} interna de Caffeine. Completa
     * en O(1) y nanosegundos, lo que la hace <b>segura para invocar directamente
     * desde la cadena reactiva</b> (operadores {@code map}, {@code flatMap}, etc.)
     * sin necesidad de {@code subscribeOn(Schedulers.boundedElastic())}.
     *
     * @return lista inmutable de instituciones activas
     * @throws IllegalStateException si el caché está vacío (no debería ocurrir
     *         si {@link #cargarAlInicio()} fue exitoso)
     */
    public List<InstitucionProps> getInstitucionesActivas() {
        List<InstitucionProps> instituciones = cache.getIfPresent(CACHE_KEY);
        if (instituciones == null) {
            throw new IllegalStateException(
                    "El catalogo no esta disponible en cache. " +
                    "Esto no deberia ocurrir si la aplicacion arranco correctamente.");
        }
        return instituciones;
    }
}
