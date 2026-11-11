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
@RequestMapping("/api/v1/maintenance")
public class MaintenanceController extends BaseController {
    private final MaintenanceService service;
    private final QueryValidator validator;
    public MaintenanceController(MaintenanceService service,QueryValidator validator,DashboardRepository repository) {
        super(repository); this.service=service; this.validator=validator;
    }
    @GetMapping("/machines/{machineId}/health")
    public ResponseEntity<ApiResponse<Page<Health>>> health(@PathVariable String machineId, @RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,
            @RequestParam(required=false) OffsetDateTime from,
            @RequestParam(required=false) OffsetDateTime to,
            @RequestParam(defaultValue="60") int limit) {
        var query=validator.series(solution,day,from,to,limit);
        return ok(service.health(validator.machine(machineId),query),query.solution());
    }
    @GetMapping("/repair-plans")
    public ResponseEntity<ApiResponse<RepairPlan>> repairPlan(@RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution, @RequestParam(required=false) OffsetDateTime planTs) {
        var query=validator.series(solution,day,null,null,500);
        return ok(service.repairPlan(query.solution(),day,planTs==null?null:planTs.toInstant()),query.solution());
    }
}
