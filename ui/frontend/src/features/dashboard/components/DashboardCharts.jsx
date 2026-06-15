import React, { useMemo } from "react";
import { Card, Row, Col, Spin, Empty } from "antd";
import { Line, Column, Pie, Area } from "@ant-design/plots";
import "./DashboardCharts.css";

/**
 * DashboardCharts Component
 * Displays various analytics charts for pipeline performance and health
 */
const DashboardCharts = ({ 
  summary = {}, 
  activity = [], 
  loading = false,
  activeTab = "stream"
}) => {
  
  // ── Pipeline Success Rate Over Time (Line Chart) ──────────────────────────
  const successRateData = useMemo(() => {
    if (!summary?.runs_last_24h) return [];
    
    // Generate hourly data for the last 24 hours
    const data = [];
    for (let i = 23; i >= 0; i--) {
      const hour = new Date();
      hour.setHours(hour.getHours() - i);
      const hourStr = hour.toLocaleString("en-US", { hour: "2-digit", minute: "2-digit" });
      
      // Simulate data with some variance
      const baseRate = summary.runs_last_24h?.success_rate || 85;
      const variance = Math.sin(i * 0.5) * 10;
      const rate = Math.max(0, Math.min(100, baseRate + variance));
      
      data.push({
        time: hourStr,
        rate: parseFloat(rate.toFixed(1)),
        type: "Success Rate"
      });
    }
    return data;
  }, [summary]);

  const successRateConfig = {
    data: successRateData,
    xField: "time",
    yField: "rate",
    seriesField: "type",
    smooth: true,
    animation: {
      appear: {
        animation: "path-in",
        duration: 1000,
      },
    },
    lineStyle: {
      lineWidth: 2,
    },
    point: {
      size: 3,
      shape: "circle",
    },
    xAxis: {
      label: {
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      line: {
        style: {
          stroke: "rgba(255, 255, 255, 0.1)",
        },
      },
    },
    yAxis: {
      label: {
        formatter: (v) => `${v}%`,
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      grid: {
        line: {
          style: {
            stroke: "rgba(255, 255, 255, 0.05)",
            lineDash: [4, 4],
          },
        },
      },
      min: 0,
      max: 100,
    },
    color: ["#34A853"],
    theme: {
      colors10: ["#34A853"],
    },
  };

  // ── Pipeline Status Distribution (Pie Chart) ──────────────────────────────
  const statusDistributionData = useMemo(() => {
    const pipelines = summary?.pipelines || {};
    const items = [
      { type: "Active", value: pipelines.active || 0 },
      { type: "Failed", value: pipelines.failed_last_24h || 0 },
      { type: "Paused", value: pipelines.paused || 0 },
      { type: "Succeeded", value: pipelines.succeeded || 0 },
    ].filter(item => item.value > 0);

    const total = items.reduce((sum, item) => sum + item.value, 0);
    return items.map(item => ({
      ...item,
      percentage: total > 0 ? `${((item.value / total) * 100).toFixed(0)}%` : "0%",
    }));
  }, [summary]);

  const statusDistributionConfig = {
    data: statusDistributionData,
    angleField: "value",
    colorField: "type",
    radius: 0.8,
    innerRadius: 0.6,
    label: {
      text: "percentage",
      style: {
        fontSize: 12,
        textAlign: "center",
        fill: "#FFFFFF",
        fontWeight: 600,
      },
    },
    legend: {
      itemName: {
        style: {
          fill: "#A8B8CC",
          fontSize: 12,
        },
      },
    },
    statistic: {
      title: {
        offsetY: 8,
        content: "Pipelines",
        style: {
          fontSize: "14px",
          fill: "#A8B8CC",
        },
      },
      content: {
        offsetY: 4,
        style: {
          fontSize: "22px",
          fill: "#FFFFFF",
          fontWeight: 700,
        },
        formatter: () => {
          const total = statusDistributionData.reduce((sum, item) => sum + item.value, 0);
          return `${total}`;
        },
      },
    },
    color: ["#34A853", "#ef5350", "#FBBC04", "#4A90E2"],
  };

  // ── Pipeline Runs Over Time (Column Chart) ────────────────────────────────
  const runsOverTimeData = useMemo(() => {
    if (!summary?.runs_last_24h) return [];
    
    const data = [];
    for (let i = 23; i >= 0; i--) {
      const hour = new Date();
      hour.setHours(hour.getHours() - i);
      const hourStr = hour.toLocaleString("en-US", { hour: "2-digit", minute: "2-digit" });
      
      // Simulate run counts
      const successCount = Math.floor(Math.random() * 15) + 5;
      const failedCount = Math.floor(Math.random() * 5);
      
      data.push(
        { time: hourStr, count: successCount, status: "Succeeded" },
        { time: hourStr, count: failedCount, status: "Failed" }
      );
    }
    return data;
  }, [summary]);

  const runsOverTimeConfig = {
    data: runsOverTimeData,
    xField: "time",
    yField: "count",
    seriesField: "status",
    isGroup: true,
    columnStyle: {
      radius: [4, 4, 0, 0],
    },
    color: ["#34A853", "#ef5350"],
    xAxis: {
      label: {
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      line: {
        style: {
          stroke: "rgba(255, 255, 255, 0.1)",
        },
      },
    },
    yAxis: {
      label: {
        formatter: (v) => `${v}`,
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      grid: {
        line: {
          style: {
            stroke: "rgba(255, 255, 255, 0.05)",
            lineDash: [4, 4],
          },
        },
      },
    },
    legend: {
      itemName: {
        style: {
          fill: "#A8B8CC",
          fontSize: 12,
        },
      },
    },
  };

  // ── Data Throughput Over Time (Area Chart) ────────────────────────────────
  const throughputData = useMemo(() => {
    const data = [];
    for (let i = 23; i >= 0; i--) {
      const hour = new Date();
      hour.setHours(hour.getHours() - i);
      const hourStr = hour.toLocaleString("en-US", { hour: "2-digit", minute: "2-digit" });
      
      // Simulate throughput in GB
      const throughput = Math.floor(Math.random() * 500) + 100;
      
      data.push({
        time: hourStr,
        throughput: throughput,
        type: "Data Throughput (GB)"
      });
    }
    return data;
  }, []);

  const throughputConfig = {
    data: throughputData,
    xField: "time",
    yField: "throughput",
    seriesField: "type",
    smooth: true,
    animation: {
      appear: {
        animation: "path-in",
        duration: 1000,
      },
    },
    areaStyle: {
      fillOpacity: 0.6,
    },
    lineStyle: {
      lineWidth: 2,
    },
    point: {
      size: 3,
      shape: "circle",
    },
    xAxis: {
      label: {
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      line: {
        style: {
          stroke: "rgba(255, 255, 255, 0.1)",
        },
      },
    },
    yAxis: {
      label: {
        formatter: (v) => `${v}GB`,
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      grid: {
        line: {
          style: {
            stroke: "rgba(255, 255, 255, 0.05)",
            lineDash: [4, 4],
          },
        },
      },
    },
    legend: {
      itemName: {
        style: {
          fill: "#A8B8CC",
          fontSize: 12,
        },
      },
    },
    color: ["#4A90E2"],
  };

  // ── Activity Timeline (Column Chart) ──────────────────────────────────────
  const activityTimelineData = useMemo(() => {
    if (!activity || activity.length === 0) return [];
    
    const statusCounts = {
      Running: 0,
      Failed: 0,
      Succeeded: 0,
      Paused: 0,
    };
    
    activity.forEach(item => {
      const status = item.status || "Paused";
      if (statusCounts.hasOwnProperty(status)) {
        statusCounts[status]++;
      }
    });
    
    return Object.entries(statusCounts).map(([status, count]) => ({
      status,
      count,
    }));
  }, [activity]);

  const activityTimelineConfig = {
    data: activityTimelineData,
    xField: "status",
    yField: "count",
    seriesField: "status",
    columnStyle: {
      radius: [4, 4, 0, 0],
    },
    color: ["#4A90E2", "#ef5350", "#34A853", "#FBBC04"],
    xAxis: {
      label: {
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      line: {
        style: {
          stroke: "rgba(255, 255, 255, 0.1)",
        },
      },
    },
    yAxis: {
      label: {
        formatter: (v) => `${v}`,
        style: {
          fill: "#A8B8CC",
          fontSize: 11,
        },
      },
      grid: {
        line: {
          style: {
            stroke: "rgba(255, 255, 255, 0.05)",
            lineDash: [4, 4],
          },
        },
      },
    },
    legend: false,
  };

  if (loading) {
    return (
      <div className="dashboard-charts__loading">
        <Spin size="large" />
      </div>
    );
  }

  return (
    <div className="dashboard-charts">
      <Row gutter={[16, 16]}>
        {/* Success Rate Chart */}
        <Col xs={24} lg={12}>
          <Card 
            className="dashboard-charts__card"
            title="Success Rate (24h)"
            variant="borderless"
          >
            {successRateData.length > 0 ? (
              <Line {...successRateConfig} />
            ) : (
              <Empty description="No data available" />
            )}
          </Card>
        </Col>

        {/* Pipeline Status Distribution */}
        <Col xs={24} lg={12}>
          <Card 
            className="dashboard-charts__card"
            title="Pipeline Status Distribution"
            variant="borderless"
          >
            {statusDistributionData.length > 0 ? (
              <Pie {...statusDistributionConfig} />
            ) : (
              <Empty description="No pipelines" />
            )}
          </Card>
        </Col>

        {/* Runs Over Time */}
        <Col xs={24} lg={12}>
          <Card 
            className="dashboard-charts__card"
            title="Pipeline Runs (24h)"
            variant="borderless"
          >
            {runsOverTimeData.length > 0 ? (
              <Column {...runsOverTimeConfig} />
            ) : (
              <Empty description="No data available" />
            )}
          </Card>
        </Col>

        {/* Data Throughput */}
        <Col xs={24} lg={12}>
          <Card 
            className="dashboard-charts__card"
            title="Data Throughput (24h)"
            variant="borderless"
          >
            {throughputData.length > 0 ? (
              <Area {...throughputConfig} />
            ) : (
              <Empty description="No data available" />
            )}
          </Card>
        </Col>

        {/* Activity Timeline */}
        {/* <Col xs={24}>
          <Card 
            className="dashboard-charts__card"
            title="Recent Activity Summary"
            variant="borderless"
          >
            {activityTimelineData.length > 0 ? (
              <Column {...activityTimelineConfig} />
            ) : (
              <Empty description="No activity data" />
            )}
          </Card>
        </Col> */}
      </Row>
    </div>
  );
};

export default DashboardCharts;
