import React from 'react';
import { Input, Button, Typography } from 'antd';
import { SearchOutlined } from '@ant-design/icons';

const { Text } = Typography;

/**
 * ConnectorFilters - Reusable search + category filter bar for connector selection pages
 *
 * @param {Object}   props
 * @param {string}   props.searchQuery          - Current search input value
 * @param {Function} props.onSearchChange       - Callback (value: string) => void
 * @param {string[]} props.categories           - List of category labels (e.g. ["All", "Pub/Sub", ...])
 * @param {string}   props.selectedCategory     - Currently active category
 * @param {Function} props.onCategoryChange     - Callback (category: string) => void
 * @param {string}   [props.searchPlaceholder]  - Optional placeholder text for search input
 */
const ConnectorFilters = ({
  searchQuery,
  onSearchChange,
  categories,
  selectedCategory,
  onCategoryChange,
  searchPlaceholder = 'Search connectors...',
}) => {
  return (
    <div className="connector-selection-filters">
      <Input
        prefix={<SearchOutlined className="connector-search-icon" />}
        placeholder={searchPlaceholder}
        value={searchQuery}
        onChange={(e) => onSearchChange(e.target.value)}
        className="connector-search-input"
        allowClear
      />

      <div className="connector-category-filters">
        {categories.map((category) => {
          const isActive = selectedCategory === category;
          return (
            <Button
              key={category}
              className={`connector-category-btn${isActive ? ' active' : ''}`}
              onClick={() => onCategoryChange(category)}
              type={isActive ? 'primary' : 'default'}
              ghost={isActive}
            >
              {category}
            </Button>
          );
        })}
      </div>
    </div>
  );
};

export default ConnectorFilters;