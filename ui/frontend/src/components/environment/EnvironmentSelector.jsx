import React from "react";
import { Select, Spin } from "antd";
import { useSelector, useDispatch } from "react-redux";
import {
  selectEnvironments,
  selectSelectedEnvironmentId,
  selectEnvironmentsLoading,
  setSelectedEnvironment,
} from "@/features/environments/environmentsSlice";

const { Option } = Select;

export const EnvironmentSelector = ({ 
  placeholder = "Select Environment",
  style = { minWidth: 200 },
  size = "middle",
  ...props 
}) => {
  const dispatch = useDispatch();
  const environments = useSelector(selectEnvironments);
  const selectedEnvironmentId = useSelector(selectSelectedEnvironmentId);
  const loading = useSelector(selectEnvironmentsLoading);

  const handleChange = (envId) => {
    dispatch(setSelectedEnvironment(envId));
  };

  return (
    <Select
      value={selectedEnvironmentId}
      onChange={handleChange}
      placeholder={placeholder}
      style={style}
      size={size}
      loading={loading}
      notFoundContent={loading ? <Spin size="small" /> : "No environments found"}
      {...props}
    >
      {environments.map((env) => (
        <Option key={env.env_id} value={env.env_id}>
          <div>
            <div style={{ fontWeight: 500 }}>{env.name}</div>
            <div style={{ fontSize: "12px", color: "#666" }}>
              {env.gcp_project_id} • {env.region}
            </div>
          </div>
        </Option>
      ))}
    </Select>
  );
};