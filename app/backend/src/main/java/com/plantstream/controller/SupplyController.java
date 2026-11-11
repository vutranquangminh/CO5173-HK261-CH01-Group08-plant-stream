package com.plantstream.controller;
import com.plantstream.common.*;
import com.plantstream.dto.DashboardDtos.*;
import com.plantstream.repository.DashboardRepository;
import com.plantstream.service.*;
import jakarta.servlet.http.HttpServletRequest;
import java.time.*;
import java.util.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/supply")
public class SupplyController extends BaseController {
    private final SupplyService service;
    private final QueryValidator validator;
    public SupplyController(SupplyService service,QueryValidator validator,DashboardRepository repository) {
        super(repository); this.service=service; this.validator=validator;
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
    @GetMapping("/inventory")
    public ResponseEntity<ApiResponse<Inventories>> inventory(@RequestParam List<String> materials,@RequestParam(defaultValue="A") String solution,
            HttpServletRequest request) {
        // Spring trims tokens when converting one comma-separated query value to a List.
        // Validate original decoded tokens as well, keeping the documented no-padding rule.
        for (String raw : request.getParameterValues("materials"))
            for (String token : raw.split(",", -1)) validator.id("materials", token);
        var selected=Solution.parse(solution);
        return ok(service.inventory(selected,validator.materials(materials)),selected);
    }
    @GetMapping("/forecast")
    public ResponseEntity<ApiResponse<Forecasts>> forecast(@RequestParam String material,
            @RequestParam LocalDate fromDate,@RequestParam LocalDate toDate,@RequestParam(defaultValue="A") String solution) {
        var selected=Solution.parse(solution); validator.id("material",material); validator.forecastDates(fromDate,toDate);
        return ok(service.forecast(selected,material,fromDate,toDate),selected);
    }
}
