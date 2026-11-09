package com.plantstream.controller;

import com.plantstream.common.*;
import com.plantstream.exception.BadRequestException;
import com.plantstream.repository.*;
import com.plantstream.service.*;
import java.time.LocalDate;
import java.util.Map;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api/v1/dashboard")
public class DashboardStreamController extends BaseController {
    private final DashboardEvents events;
    private final DashboardHistory history;
    private final QueryValidator validator;
    public DashboardStreamController(DashboardEvents events,DashboardHistory history,QueryValidator validator,DashboardRepository repository) {
        super(repository); this.events=events; this.history=history; this.validator=validator;
    }
    @GetMapping(value="/events",produces=MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> events(@RequestParam String section,@RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,@RequestParam(defaultValue="L1") String line,
            @RequestParam(defaultValue="L1-CAPPER") String machine,@RequestParam(defaultValue="CAP") String material,
            @RequestParam(defaultValue="BATCH-001") String batch) {
        var selection=LiveSelection.of(validator,section,solution,day,line,machine,material,batch);
        return ResponseEntity.ok().header("Cache-Control","no-cache, no-transform").header("X-Accel-Buffering","no")
                .body(events.subscribe(selection));
    }
    @GetMapping("/history")
    public ResponseEntity<?> history(@RequestParam String section,@RequestParam LocalDate day,
            @RequestParam(defaultValue="A") String solution,@RequestParam(defaultValue="L1") String line,
            @RequestParam(defaultValue="L1-CAPPER") String machine,@RequestParam(defaultValue="CAP") String material,
            @RequestParam(defaultValue="BATCH-001") String batch,@RequestParam(defaultValue="100") int limit) {
        if(limit<1 || limit>500) throw new BadRequestException("limit","Must be between 1 and 500");
        var selection=LiveSelection.of(validator,section,solution,day,line,machine,material,batch);
        return ok(Map.of("items",history.read(selection,limit),"enabled",history.enabled(),"limit",limit),selection.solution());
    }
}
