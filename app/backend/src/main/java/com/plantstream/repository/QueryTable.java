package com.plantstream.repository;
public enum QueryTable {
    OEE("oee_by_line","line","minute_ts","line,day,minute_ts,availability,performance,quality,oee,last_event_ts,write_ts"),
    ALERT("alerts","target","ts","target,day,ts,kind,br,severity,message,value,threshold,write_ts"),
    HEALTH("machine_health","machine_id","ts","machine_id,line,day,ts,health,z_vibration,z_temp,z_current,z_max,last_event_ts,write_ts"),
    REPAIR("repair_plan","day","plan_ts","day,plan_ts,rank,machine_id,line,risk,health_now,health_slope_24h,days_since_maint,next_stop_ts,reason,write_ts"),
    DEFECT("defect_rate","line","minute_ts","line,day,minute_ts,total,defects,defect_rate,defects_by_type,last_event_ts,write_ts"),
    BOTTLE("defective_bottles","line","ts","line,day,ts,bottle_id,batch_id,result,score,write_ts"),
    TRACE("batch_trace","batch_id","write_ts","batch_id,line,product,start_ts,end_ts,lots,bottles_total,defects,defect_rate,vibration_avg,temp_avg,pressure_avg,current_avg,worst_machine,write_ts"),
    INVENTORY("inventory_now","material","write_ts","material,qty_on_hand,consumed_last_min,demand_next_8h,hours_left,reorder_point,lead_time_days,last_event_ts,write_ts"),
    FORECAST("material_forecast","material","forecast_date","material,forecast_date,forecast_qty,ma7_daily,qty_on_hand,reorder_date,lead_time_days,generated_ts,write_ts");
    public final String table, entityKey, timeKey, columns;
    QueryTable(String table, String entityKey, String timeKey, String columns) {
        this.table=table; this.entityKey=entityKey; this.timeKey=timeKey; this.columns=columns;
    }
}
