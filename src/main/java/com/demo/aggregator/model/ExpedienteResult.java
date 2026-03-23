package com.demo.aggregator.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ExpedienteResult {

    private String status;
    private String body;
    private String endpoint;

    public static final String SUCCESS      = "SUCCESS";
    public static final String ERROR        = "ERROR";
    public static final String TIMEOUT      = "TIMEOUT";
    public static final String CIRCUIT_OPEN = "CIRCUIT_OPEN";
}
