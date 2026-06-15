import React from 'react';
import { Button, Tag, Empty, Typography } from 'antd';

const { Text } = Typography;

/**
 * ConnectorGrid - Reusable connector card grid for connector selection pages
 *
 * @param {Object}    props
 * @param {Array}     props.connectors              - Filtered list of connector objects to display
 * @param {Function}  props.onSelect                - Callback (connector) => void on card/button click
 * @param {Function}  props.onClearSearch           - Callback () => void to reset search on empty state
 * @param {number}    props.totalCount              - Total visible connector count (for meta row)
 * @param {string}    [props.sortLabel]             - Sort label text, defaults to "Popularity"
 * @param {string}    [props.emptyText]             - Custom empty state message
 */
const ConnectorGrid = ({
  connectors,
  onSelect,
  onClearSearch,
  totalCount,
  sortLabel = 'Popularity',
  emptyText = 'No connectors found matching your search.',
}) => {
  return (
    <>
      {/* Meta row */}
      <div className="connector-selection-meta">
        <Text className="connector-count">
          {totalCount} {totalCount === 1 ? 'connector' : 'connectors'}
        </Text>
        <div className="connector-sort">
          <Text className="connector-sort-label">sort by:</Text>
          <Button type="text" className="connector-sort-btn active">
            {sortLabel}
          </Button>
        </div>
      </div>

      {/* Grid or Empty State */}
      {connectors.length > 0 ? (
        <div className="connector-grid">
          {connectors.map((connector) => (
            <div
              key={connector.id}
              className={`connector-card ${connector.comingSoon ? 'connector-card--disabled' : ''}`}
              onClick={() => onSelect(connector)}
            >
              {connector.popular && !connector.comingSoon && (
                <span className="connector-badge connector-badge--popular">POPULAR</span>
              )}
              {connector.comingSoon && (
                <span className="connector-badge connector-badge--coming-soon">COMING SOON</span>
              )}

              <div className="connector-card-content">
                <div className="connector-card-icon">{connector.icon}</div>

                <Text strong className="connector-card-title">
                  {connector.name}
                </Text>

                <Text className="connector-card-description">{connector.description}</Text>

                <div className="connector-card-tags">
                  {connector.tags.map((tag) => (
                    <Tag key={tag} className="connector-tag">
                      {tag}
                    </Tag>
                  ))}
                </div>

                {!connector.comingSoon && (
                  <Button
                    type="primary"
                    block
                    className="connector-card-select-btn"
                    onClick={(e) => {
                      e.stopPropagation();
                      onSelect(connector);
                    }}
                  >
                    Select
                  </Button>
                )}
              </div>
            </div>
          ))}
        </div>
      ) : (
        <Empty
          image={<span className="connector-empty-icon">🔍</span>}
          description={<Text className="connector-empty-text">{emptyText}</Text>}
          className="connector-empty-state"
        >
          <Button type="primary" className="connector-empty-btn" onClick={onClearSearch}>
            Clear search
          </Button>
        </Empty>
      )}
    </>
  );
};

export default ConnectorGrid;