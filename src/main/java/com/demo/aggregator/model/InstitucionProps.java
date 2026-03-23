package com.demo.aggregator.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;


@Data
@NoArgsConstructor
@AllArgsConstructor
public class InstitucionProps {

    private String clave;
    private String nombre;
    private String endpoint;
    private String apiKey;
    private int    timeoutSeconds;
    private String estado;
}
