package com.demo.aggregator.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class AggregatedResponse {

    private String globalStatus;
    private Map<String, ExpedienteResult> resultados;
}
