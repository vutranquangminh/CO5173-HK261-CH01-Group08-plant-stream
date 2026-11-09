package com.plantstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.common.QueryValidator;
import com.plantstream.service.*;
import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("mock")
class DashboardSseHttpTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper json;
    @MockitoSpyBean LiveDashboardReads reads;
    private final HttpClient client=HttpClient.newHttpClient();
    private HttpResponse<InputStream> open(String query) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/v1/dashboard/events?day=2026-10-29&"+query))
                .timeout(Duration.ofSeconds(10)).header("Accept","text/event-stream").build(),HttpResponse.BodyHandlers.ofInputStream());
    }
    private String data(BufferedReader reader,String wanted) throws Exception {
        String event="",line;
        while((line=reader.readLine())!=null) {
            if(line.startsWith("event:")) event=line.substring(6).trim();
            if(line.startsWith("data:") && event.equals(wanted)) return line.substring(5).trim();
        }
        throw new AssertionError("SSE closed before "+wanted);
    }
    @ParameterizedTest @CsvSource({"production,A","production,B","maintenance,A","maintenance,B","quality,A","quality,B","supply,A","supply,B"})
    @Timeout(15)
    void streamsAllEightBusinessRequirementsForEitherSolution(String section,String solution) throws Exception {
        var response=open("section="+section+"&solution="+solution);
        assertEquals(200,response.statusCode());
        assertTrue(response.headers().firstValue("content-type").orElseThrow().contains("text/event-stream"));
        assertEquals("no",response.headers().firstValue("x-accel-buffering").orElseThrow());
        try(var reader=new BufferedReader(new InputStreamReader(response.body()))) {
            var payload=json.readTree(data(reader,"dashboard"));
            assertEquals(solution,payload.at("/meta/solution").asText());
            assertEquals("mock",payload.at("/meta/source").asText());
            assertTrue(payload.at("/data/alerts/items").isArray());
            assertTrue(payload.at("/data/snapshot/forecast").isArray());
            assertTrue(payload.at("/data/snapshot/oee").isArray());
        }
    }
    @Test @Timeout(20)
    void sendsChangesAndRecoversFromDataFailureOnTheSameOpenResponse() throws Exception {
        var selection=LiveSelection.of(new QueryValidator(),"supply","A",LocalDate.parse("2026-10-29"),"L2","L2-CAPPER","RECOVERY","RECOVERY");
        var first=new LiveDashboardReads.Update(Map.of("inventory",List.of(Map.of("qtyOnHand",100))),Map.of("items",List.of()));
        var second=new LiveDashboardReads.Update(Map.of("inventory",List.of(Map.of("qtyOnHand",90))),Map.of("items",List.of()));
        doReturn(first).doThrow(new IllegalStateException("test outage")).doReturn(second).when(reads).load(selection);
        var response=open("section=supply&solution=A&line=L2&machine=L2-CAPPER&material=RECOVERY&batch=RECOVERY");
        try(var reader=new BufferedReader(new InputStreamReader(response.body()))) {
            assertEquals(100,json.readTree(data(reader,"dashboard")).at("/data/snapshot/inventory/0/qtyOnHand").asInt());
            assertTrue(json.readTree(data(reader,"stream-error")).has("message"));
            assertEquals(90,json.readTree(data(reader,"dashboard")).at("/data/snapshot/inventory/0/qtyOnHand").asInt());
        }
    }
    @Test
    void rejectsInvalidSelectionsBeforeOpeningAStreamAndBoundsHistoryReads() throws Exception {
        var response=client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/v1/dashboard/events?section=unknown&day=2026-10-29")).build(),HttpResponse.BodyHandlers.ofString());
        assertEquals(400,response.statusCode());
        var history=client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/v1/dashboard/history?section=supply&day=2026-10-29&limit=501")).build(),HttpResponse.BodyHandlers.ofString());
        assertEquals(400,history.statusCode());
    }
}
