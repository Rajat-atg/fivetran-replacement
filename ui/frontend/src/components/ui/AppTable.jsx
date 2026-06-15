import React from "react";
import { Table } from "antd";

const DEFAULT_PAGINATION = {
  pageSize: 10,
  showSizeChanger: true,
  showTotal: (total) => `Total ${total} items`,
};

const AppTable = ({ pagination, ...props }) => (
  <Table
    pagination={pagination === false ? false : { ...DEFAULT_PAGINATION, ...pagination }}
    scroll={{ x: "max-content" }}
    {...props}
  />
);

export default AppTable;
