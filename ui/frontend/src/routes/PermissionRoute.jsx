/**
 * PermissionRoute — route-level RBAC guard.
 *
 * Wraps a page component and redirects (or shows a 403 element) when the
 * current user does not hold the required capability.
 *
 * Usage in AppRoutes.jsx:
 *
 *   import PermissionRoute from './PermissionRoute';
 *
 *   <Route
 *     path="system/admin"
 *     element={
 *       <PermissionRoute permission="deployment.write">
 *         <SystemAdminPage />
 *       </PermissionRoute>
 *     }
 *   />
 *
 * Props:
 *   permission  {string | string[]}  - required capability/capabilities
 *   mode        {'any'|'all'}        - matching mode (default: 'any')
 *   redirectTo  {string}             - where to send denied users
 *                                      (default: '/dashboard')
 *   fallback    {ReactNode}          - render this instead of redirecting
 *                                      (optional override)
 */

import React from 'react';
import { Navigate, useLocation } from 'react-router-dom';
import usePermission from '../hooks/usePermission';

const PermissionRoute = ({
  children,
  permission,
  mode = 'any',
  redirectTo = '/dashboard',
  fallback,
}) => {
  const allowed = usePermission(permission, mode);
  const location = useLocation();

  if (allowed) return children;

  if (fallback) return fallback;

  return (
    <Navigate
      to={redirectTo}
      state={{ from: location, reason: 'insufficient_permissions', required: permission }}
      replace
    />
  );
};

export default PermissionRoute;
