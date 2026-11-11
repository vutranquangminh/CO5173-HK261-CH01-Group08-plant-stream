package com.plantstream.controller;
import com.plantstream.common.*;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.repository.DashboardRepository;
import com.plantstream.service.*;
import java.time.*;
import java.util.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/production")
public class ProductionController extends BaseController {
    private final ProductionService service;
    private final QueryValidator validator;
    public ProductionController(ProductionService service,QueryValidator validator,DashboardRepository repository) {
        super(repository); this.service=service; this.validator=validator;
    }
    @GetMapping("/lines/{line}/oee")
    public ResponseEntity<ApiResponse<Page<Oee>>> oee(@PathVariable String line, @RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,
            @RequestParam(required=false) OffsetDateTime from,
            @RequestParam(required=false) OffsetDateTime to,
            @RequestParam(defaultValue="60") int limit) {
        var query=validator.series(solution,day,from,to,limit);
        return ok(service.oee(validator.line(line),query),query.solution());
    }
    @GetMapping("/alerts")
    public ResponseEntity<ApiResponse<Page<Alert>>> alerts(@RequestParam String target, @RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,
            @RequestParam(required=false) OffsetDateTime from,
            @RequestParam(required=false) OffsetDateTime to,
            @RequestParam(defaultValue="60") int limit) {
        var query=validator.series(solution,day,from,to,limit);
        return ok(service.alerts(validator.id("target",target),query),query.solution());
    }
}
