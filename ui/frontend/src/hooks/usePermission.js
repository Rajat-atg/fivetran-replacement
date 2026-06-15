/**
 * usePermission — single source of truth for RBAC capability checks.
 *
 * Reads the `rbac_capabilities` array that was written to localStorage
 * immediately after login by useAuth.fetchAndStoreRbacCapabilities().
 *
 * Usage:
 *   const canWrite = usePermission('pipeline.write');
 *   const canAny   = usePermission(['pipeline.write', 'pipeline.execute'], 'any');
 *   const canAll   = usePermission(['pipeline.read', 'pipeline.write'],    'all');
 */

import { useEffect, useMemo, useState } from 'react';
import { STORAGE_KEYS } from '../utils/constants';

const readStoredCapabilities = () => {
  try {
    const raw = localStorage.getItem(STORAGE_KEYS.RBAC_CAPABILITIES);
    if (!raw) return [];

    const capabilities = JSON.parse(raw);
    return Array.isArray(capabilities) ? capabilities : [];
  } catch {
    return [];
  }
};

/**
 * @param {string | string[]} permission  - A single capability or an array of capabilities.
 * @param {'any'|'all'} mode             - 'any' (default): at least one must match.
 *                                         'all': every capability must be present.
 * @returns {boolean}
 */
const usePermission = (permission, mode = 'any') => {
  const [capabilities, setCapabilities] = useState(readStoredCapabilities);

  useEffect(() => {
    const updateCapabilities = () => {
      setCapabilities(readStoredCapabilities());
    };

    window.addEventListener('storage', updateCapabilities);
    window.addEventListener('rbac_capabilities_updated', updateCapabilities);

    return () => {
      window.removeEventListener('storage', updateCapabilities);
      window.removeEventListener('rbac_capabilities_updated', updateCapabilities);
    };
  }, []);

  return useMemo(() => {
    const permissions = Array.isArray(permission) ? permission : [permission];

    if (mode === 'all') {
      return permissions.every((p) => capabilities.includes(p));
    }
    // default: 'any'
    return permissions.some((p) => capabilities.includes(p));
  }, [capabilities, permission, mode]);
};

export default usePermission;
