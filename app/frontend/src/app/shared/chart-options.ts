import type { EChartsCoreOption } from 'echarts/core';
export function trend(
  points: { time: string; value: number | null }[],
  label: string,
  color = '#087e73',
  percent = false,
): EChartsCoreOption {
  const sorted = [...points].sort((a, b) => a.time.localeCompare(b.time));
  return {
    animationDuration: 350,
    grid: { left: 48, right: 20, top: 25, bottom: 35 },
    tooltip: { trigger: 'axis' },
    xAxis: {
      type: 'category',
      boundaryGap: false,
      data: sorted.map((p) =>
        new Date(p.time).toLocaleTimeString('en-GB', {
          timeZone: 'Asia/Ho_Chi_Minh',
          hour: '2-digit',
          minute: '2-digit',
        }),
      ),
      axisLine: { lineStyle: { color: '#dce4e2' } },
      axisLabel: { color: '#798885', fontSize: 10 },
      axisTick: { show: false },
    },
    yAxis: {
      type: 'value',
      min: percent ? 0 : undefined,
      max: percent ? 100 : undefined,
      axisLabel: { color: '#798885', fontSize: 10, formatter: percent ? '{value}%' : '{value}' },
      splitLine: { lineStyle: { color: '#edf1ef', type: 'dashed' } },
    },
    series: [
      {
        name: label,
        type: 'line',
        smooth: 0.3,
        showSymbol: sorted.length < 5,
        connectNulls: false,
        data: sorted.map((p) => (p.value === null ? null : percent ? p.value * 100 : p.value)),
        lineStyle: { width: 2.5, color },
        itemStyle: { color },
        areaStyle: { color, opacity: 0.07 },
      },
    ],
  };
}
export function bars(
  labels: string[],
  values: (number | null)[],
  label: string,
): EChartsCoreOption {
  return {
    grid: { left: 48, right: 20, top: 25, bottom: 50 },
    tooltip: { trigger: 'axis' },
    xAxis: {
      type: 'category',
      data: labels,
      axisLabel: { color: '#798885', fontSize: 10 },
      axisLine: { lineStyle: { color: '#dce4e2' } },
      axisTick: { show: false },
    },
    yAxis: {
      type: 'value',
      axisLabel: { color: '#798885', fontSize: 10 },
      splitLine: { lineStyle: { color: '#edf1ef', type: 'dashed' } },
    },
    series: [
      {
        name: label,
        type: 'bar',
        barMaxWidth: 44,
        data: values,
        itemStyle: { color: '#087e73', borderRadius: [5, 5, 0, 0] },
      },
    ],
  };
}
