/**
 * PermissionGate — declarative wrapper that renders children only when
 * the current user holds the required RBAC capability/capabilities.
 *
 * Props:
 *   permission  {string | string[]}  - capability or array of capabilities
 *   mode        {'any'|'all'}        - matching mode (default: 'any')
 *   fallback    {ReactNode}          - what to render when access is denied
 *                                      (default: nothing)
 *
 * Examples:
 *
 *   // Show button only to users who can write pipelines
 *   <PermissionGate permission="pipeline.write">
 *     <button onClick={createPipeline}>New Pipeline</button>
 *   </PermissionGate>
 *
 *   // Show disabled placeholder for users without access
 *   <PermissionGate
 *     permission="deployment.write"
 *     fallback={<span title="Requires deployment.write">🔒 Admin only</span>}
 *   >
 *     <button onClick={deploy}>Deploy</button>
 *   </PermissionGate>
 *
 *   // Require BOTH capabilities
 *   <PermissionGate permission={['pipeline.write', 'env.write']} mode="all">
 *     <AdvancedButton />
 *   </PermissionGate>
 */

import React from 'react';
import usePermission from '../hooks/usePermission';

const PermissionGate = ({ permission, mode = 'any', fallback = null, children }) => {
  const allowed = usePermission(permission, mode);
  return allowed ? children : fallback;
};

export default PermissionGate;
