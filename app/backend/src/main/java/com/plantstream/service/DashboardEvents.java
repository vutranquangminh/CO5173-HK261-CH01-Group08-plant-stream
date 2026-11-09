package com.plantstream.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.plantstream.common.ApiResponse;
import com.plantstream.repository.*;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** One scheduled Cassandra read per active selection, shared by its SSE subscribers. */
@Service
public class DashboardEvents {
    private final LiveDashboardReads reads;
    private final DashboardRepository repository;
    private final DashboardHistory history;
    private final ObjectMapper json;
    private final ScheduledExecutorService executor=Executors.newScheduledThreadPool(4,r->{var t=new Thread(r,"dashboard-sse");t.setDaemon(true);return t;});
    private final Map<LiveSelection,Channel> channels=new HashMap<>();
    private long sequence;
    private class Channel {
        final LiveSelection selection;
        final Set<SseEmitter> clients=ConcurrentHashMap.newKeySet();
        ScheduledFuture<?> task;
        String previous, saved;
        volatile LiveDashboardReads.Update latest;
        long heartbeat;
        long savedAt;
        Channel(LiveSelection selection) { this.selection=selection; }
    }
    public DashboardEvents(LiveDashboardReads reads, DashboardRepository repository, DashboardHistory history,ObjectMapper json) {
        this.reads=reads; this.repository=repository; this.history=history; this.json=json;
    }
    public synchronized SseEmitter subscribe(LiveSelection selection) {
        if (channels.size()>=64 && !channels.containsKey(selection) || channels.values().stream().mapToInt(c->c.clients.size()).sum()>=256)
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS,"Too many active streams");
        Channel channel=channels.computeIfAbsent(selection,Channel::new);
        SseEmitter emitter=new SseEmitter(0L);
        channel.clients.add(emitter);
        emitter.onCompletion(()->remove(channel,emitter));
        emitter.onTimeout(()->{ remove(channel,emitter); emitter.complete(); });
        emitter.onError(error->remove(channel,emitter));
        // Always send a fresh full snapshot to new/reconnecting clients; IDs are diagnostics, not a replay cursor.
        if (channel.latest!=null) send(channel,emitter,"dashboard",ApiResponse.success(channel.latest,selection.solution(),repository.source()));
        else send(channel,emitter,"connected",Map.of("historyEnabled",history.enabled()));
        if (channel.task==null) channel.task=executor.scheduleWithFixedDelay(()->sample(channel),0,2,TimeUnit.SECONDS);
        return emitter;
    }
    private synchronized void remove(Channel channel,SseEmitter emitter) {
        channel.clients.remove(emitter);
        if (channel.clients.isEmpty() && channels.remove(channel.selection,channel) && channel.task!=null) channel.task.cancel(false);
    }
    private synchronized String nextId() { return Instant.now().toEpochMilli()+"-"+(++sequence); }
    private void send(Channel channel,SseEmitter emitter,String event,Object value) {
        try { emitter.send(SseEmitter.event().name(event).id(nextId()).reconnectTime(3000).data(value)); }
        catch (Exception ex) { remove(channel,emitter); emitter.completeWithError(ex); }
    }
    private void broadcast(Channel channel,String event,Object value) { for(var client:channel.clients) send(channel,client,event,value); }
    private void sample(Channel channel) {
        try {
            var update=reads.load(channel.selection);
            String fingerprint=json.writeValueAsString(update);
            boolean changed=!fingerprint.equals(channel.previous);
            channel.latest=update;
            if (changed) {
                channel.previous=fingerprint;
                broadcast(channel,"dashboard",ApiResponse.success(update,channel.selection.solution(),repository.source()));
            }
            if (history.enabled() && !fingerprint.equals(channel.saved) && !channel.clients.isEmpty()
                    && (channel.savedAt==0 || System.nanoTime()-channel.savedAt>=TimeUnit.SECONDS.toNanos(10))) {
                try { history.save(channel.selection,json.writeValueAsString(LiveDashboardReads.historyView(update)),Instant.now());
                    channel.saved=fingerprint; channel.savedAt=System.nanoTime(); }
                catch (Exception ex) {
                    LoggerFactory.getLogger(getClass()).warn("Cassandra dashboard history write failed",ex);
                    broadcast(channel,"history-error",Map.of("message","Live data available; history storage is temporarily unavailable"));
                }
            }
            if (System.nanoTime()-channel.heartbeat>TimeUnit.SECONDS.toNanos(15)) {
                channel.heartbeat=System.nanoTime();
                broadcast(channel,"heartbeat",Map.of("at",Instant.now().toString()));
            }
        } catch (Exception ex) {
            LoggerFactory.getLogger(getClass()).warn("SSE dashboard read failed",ex);
            channel.previous=null; // Recovery must resend even if the recovered data matches the last good snapshot.
            broadcast(channel,"stream-error",Map.of("message","Dashboard data temporarily unavailable; retrying on the same stream"));
        }
    }
    @PreDestroy public synchronized void close() {
        executor.shutdownNow();
        for(var channel:List.copyOf(channels.values())) for(var client:List.copyOf(channel.clients)) client.complete();
        channels.clear();
    }
}
