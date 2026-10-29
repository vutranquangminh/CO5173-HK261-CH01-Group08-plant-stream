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
@RequestMapping("/api/v1/quality")
public class QualityController extends BaseController {
    private final QualityService service;
    private final QueryValidator validator;
    public QualityController(QualityService service,QueryValidator validator,DashboardRepository repository) {
        super(repository); this.service=service; this.validator=validator;
    }
    @GetMapping("/defect-rates")
    public ResponseEntity<ApiResponse<Page<DefectRate>>> defects(@RequestParam String line, @RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,
            @RequestParam(required=false) OffsetDateTime from,
            @RequestParam(required=false) OffsetDateTime to,
            @RequestParam(defaultValue="60") int limit) {
        var query=validator.series(solution,day,from,to,limit);
        return ok(service.defects(validator.line(line),query),query.solution());
    }
    @GetMapping("/defective-bottles")
    public ResponseEntity<ApiResponse<Page<Bottle>>> bottles(@RequestParam String line, @RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,
            @RequestParam(required=false) OffsetDateTime from,
            @RequestParam(required=false) OffsetDateTime to,
            @RequestParam(defaultValue="60") int limit) {
        var query=validator.series(solution,day,from,to,limit);
        return ok(service.bottles(validator.line(line),query),query.solution());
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
    @GetMapping("/batches/{batchId}/trace")
    public ResponseEntity<ApiResponse<BatchTrace>> trace(@PathVariable String batchId,@RequestParam(defaultValue="A") String solution) {
        var selected=Solution.parse(solution);
        return ok(service.trace(selected,validator.id("batchId",batchId)),selected);
    }
}
