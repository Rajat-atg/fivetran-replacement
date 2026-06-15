import React from 'react';
import { Typography } from 'antd';

const { Title, Paragraph } = Typography;

/**
 * PipelineHeader - Reusable header component for pipeline pages
 * @param {Object} props
 * @param {string} props.title - The main heading text
 * @param {string} props.subtitle - The descriptive subtitle text
 */
const PipelineHeader = ({ title, subtitle }) => {
  return (
    <div className="pipeline-header">
      <Title level={2} className="pipeline-title">
        {title}
      </Title>
      <Paragraph className="pipeline-subtitle">
        {subtitle}
      </Paragraph>
    </div>
  );
};

export default PipelineHeader;
