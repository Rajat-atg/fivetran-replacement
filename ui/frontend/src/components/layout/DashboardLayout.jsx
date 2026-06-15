import React, { useState } from "react";
import { Layout } from "antd";

import "./DashboardLayout.css";

const { Content } = Layout;

const DashboardLayout = ({ children, activeTab = "batch" }) => {
  const [collapsed, setCollapsed] = useState(false);

  return (
    <Layout className="dashboard-layout">
      {/* <DashboardSidebar collapsed={collapsed} /> */}
      <Layout className="dashboard-main-layout">
        {/* <DashboardTopBar activeTab={activeTab} /> */}
        <Content className="dashboard-content">
          {children}
        </Content>
      </Layout>
    </Layout>
  );
};

export default DashboardLayout;
