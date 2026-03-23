package com.demo.aggregator.repository;

import com.demo.aggregator.model.InstitucionProps;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;


@Slf4j
@Repository
@RequiredArgsConstructor
public class CatalogoRepository {

      private static final String SQL_ACTIVAS =
            "SELECT clave, nombre, endpoint, api_key, timeout_seconds, estado " +
            "FROM catalogo_instituciones " +
            "WHERE estado = 'ACTIVO'";

    private final JdbcTemplate jdbcTemplate;

    /**
     * Carga todas las instituciones con {@code estado = 'ACTIVO'} desde PostgreSQL.
     *
     * <p>Este método es <b>bloqueante</b>. Solo debe invocarse desde el hilo
     * de arranque o desde el hilo del {@code TaskScheduler} de Spring,
     * nunca desde la cadena reactiva de WebFlux.
     *
     * @return lista de instituciones activas; puede estar vacía si no hay registros
     * @throws org.springframework.dao.DataAccessException si hay error de conexión o SQL
     */
    public List<InstitucionProps> findAllActivas() {
        log.debug("Consultando catalogo_instituciones en PostgreSQL...");
        return jdbcTemplate.query(SQL_ACTIVAS, (rs, rowNum) -> new InstitucionProps(
                rs.getString("clave"),
                rs.getString("nombre"),
                rs.getString("endpoint"),
                rs.getString("api_key"),
                rs.getInt("timeout_seconds"),
                rs.getString("estado")
        ));
    }
}
