package com.demo.aggregator.controller;

import com.demo.aggregator.model.AggregatedResponse;
import com.demo.aggregator.service.ExpedienteService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@Slf4j
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class ExpedienteController {

    private final ExpedienteService expedienteService;

    @GetMapping("/expediente")
    public Mono<AggregatedResponse> consultar(@RequestParam String rfc) {
        return expedienteService.consultar(rfc);
    }
}
