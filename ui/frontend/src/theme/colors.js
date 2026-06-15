/**
 * features/theme/colors.js
 *
 * Single source of truth for all color values used in JavaScript.
 * Values here MUST match the CSS variables in theme.css.
 *
 * Usage rules:
 *   CSS files       → var(--color-primary)        never import this file
 *   ThemeProvider   → COLORS.PRIMARY.DARK          raw hex for Ant Design tokens
 *   JSX inline      → CSS_VARS.PRIMARY             returns the var() string, stays theme-aware
 */

// ─── Raw palette ──────────────────────────────────────────────────────────────
// Each entry has DARK (default theme) and LIGHT values.
// Maps 1:1 to theme.css :root and [data-theme="light"] blocks.

export const COLORS = {

  // ─── Brand ──────────────────────────────────────────────────
  PRIMARY: {
    DARK:         '#4A90E2',
    DARK_HOVER:   '#5BA3F5',
    DARK_ACTIVE:  '#3A7BC8',
    LIGHT:        '#3B82F6',
    LIGHT_HOVER:  '#2563EB',
    LIGHT_ACTIVE: '#1D4ED8',
  },

  SECONDARY: {
    DARK:         '#639922',
    DARK_HOVER:   '#7AB02C',
    DARK_ACTIVE:  '#527A1C',
    LIGHT:        '#16A34A',
    LIGHT_HOVER:  '#15803D',
    LIGHT_ACTIVE: '#166534',
  },

  // ─── Status ─────────────────────────────────────────────────
  SUCCESS: {
    DARK:         '#34A853',
    DARK_LIGHT:   'rgba(52, 168, 83, 0.15)',
    DARK_BORDER:  'rgba(52, 168, 83, 0.3)',
    LIGHT:        '#10B981',
    LIGHT_LIGHT:  'rgba(16, 185, 129, 0.1)',
    LIGHT_BORDER: 'rgba(16, 185, 129, 0.3)',
  },

  ERROR: {
    DARK:         '#EF5350',
    DARK_LIGHT:   'rgba(239, 83, 80, 0.15)',
    DARK_BORDER:  'rgba(239, 83, 80, 0.3)',
    LIGHT:        '#EF4444',
    LIGHT_LIGHT:  'rgba(239, 68, 68, 0.1)',
    LIGHT_BORDER: 'rgba(239, 68, 68, 0.3)',
  },

  WARNING: {
    DARK:         '#FBBC04',
    DARK_LIGHT:   'rgba(251, 188, 4, 0.15)',
    DARK_BORDER:  'rgba(251, 188, 4, 0.3)',
    LIGHT:        '#F59E0B',
    LIGHT_LIGHT:  'rgba(245, 158, 11, 0.1)',
    LIGHT_BORDER: 'rgba(245, 158, 11, 0.3)',
  },

  INFO: {
    DARK:  '#4A90E2',
    LIGHT: '#3B82F6',
  },

  // ─── Accent ─────────────────────────────────────────────────
  CYAN: {
    DARK:  '#00BCD4',
    LIGHT: '#06B6D4',
  },

  PURPLE: {
    DARK:  '#7C3AED',
    LIGHT: '#8B5CF6',
  },

  // ─── Backgrounds ────────────────────────────────────────────
  BG: {
    DARK_PRIMARY:    '#0D1B36',
    DARK_SECONDARY:  '#0F1E38',
    DARK_TERTIARY:   '#112240',
    DARK_CARD:       'rgba(255, 255, 255, 0.04)',
    DARK_CARD_HOVER: 'rgba(255, 255, 255, 0.06)',
    LIGHT_PRIMARY:   '#F0F2F5',
    LIGHT_SECONDARY: '#FFFFFF',
    LIGHT_TERTIARY:  '#FAFAFA',
    LIGHT_CARD:      '#FFFFFF',
    LIGHT_CARD_HOVER:'#FAFAFA',
  },

  // ─── Sidebar (always dark regardless of theme) ───────────────
  SIDEBAR: {
    BG:                  '#0D1520',
    HOVER:               'rgba(99, 153, 34, 0.15)',
    DARK_SELECTED_BG:    'rgba(74, 144, 226, 0.15)',
    LIGHT_SELECTED_BG:   'rgba(16, 185, 129, 0.15)',
    TEXT:                '#D1D5DB',
    TEXT_HOVER:          '#FFFFFF',
    DARK_SELECTED_TEXT:  '#4A90E2',
    LIGHT_SELECTED_TEXT: '#16A34A',
  },

  // ─── Borders ────────────────────────────────────────────────
  BORDER: {
    DARK_PRIMARY:    'rgba(255, 255, 255, 0.08)',
    DARK_SECONDARY:  'rgba(255, 255, 255, 0.05)',
    DARK_HOVER:      'rgba(255, 255, 255, 0.15)',
    LIGHT_PRIMARY:   '#E5E7EB',
    LIGHT_SECONDARY: '#F3F4F6',
    LIGHT_HOVER:     '#D1D5DB',
  },

  // ─── Text ────────────────────────────────────────────────────
  TEXT: {
    DARK_PRIMARY:    '#FFFFFF',
    DARK_SECONDARY:  '#A8B8CC',
    DARK_TERTIARY:   '#6B829A',
    LIGHT_PRIMARY:   '#111827',
    LIGHT_SECONDARY: '#6B7280',
    LIGHT_TERTIARY:  '#9CA3AF',
  },

  // ─── Shadows ────────────────────────────────────────────────
  SHADOW: {
    DARK_CARD:   '0 2px 12px rgba(0, 0, 0, 0.25)',
    DARK_MODAL:  '0 20px 60px rgba(0, 0, 0, 0.4)',
    LIGHT_CARD:  '0 1px 3px rgba(0, 0, 0, 0.05)',
    LIGHT_MODAL: '0 8px 24px rgba(0, 0, 0, 0.12)',
    BLUE_FOCUS:  'rgba(26, 115, 232, 0.12)',
  },

  // ─── Fixed (never change with theme) ────────────────────────
  FIXED: {
    AVATAR_GRADIENT: 'linear-gradient(135deg, #1a73e8, #00bcd4)',
    WHITE:           '#FFFFFF',
  },
};


// ─── CSS variable references ──────────────────────────────────────────────────
// Use in JSX inline styles. Returns the var() string so it stays theme-aware.
// Example: <div style={{ background: CSS_VARS.BG_CARD }}>

export const CSS_VARS = {
  // Brand
  PRIMARY:          'var(--color-primary)',
  PRIMARY_HOVER:    'var(--color-primary-hover)',
  PRIMARY_LIGHT:    'var(--color-primary-light)',
  SECONDARY:        'var(--color-secondary)',

  // Status
  SUCCESS:          'var(--color-success)',
  SUCCESS_LIGHT:    'var(--color-success-light)',
  SUCCESS_BORDER:   'var(--color-success-border)',
  ERROR:            'var(--color-error)',
  ERROR_LIGHT:      'var(--color-error-light)',
  ERROR_BORDER:     'var(--color-error-border)',
  WARNING:          'var(--color-warning)',
  WARNING_LIGHT:    'var(--color-warning-light)',
  WARNING_BORDER:   'var(--color-warning-border)',

  // Backgrounds
  BG_PRIMARY:       'var(--bg-primary)',
  BG_SECONDARY:     'var(--bg-secondary)',
  BG_TERTIARY:      'var(--bg-tertiary)',
  BG_CARD:          'var(--bg-card)',
  BG_CARD_HOVER:    'var(--bg-card-hover)',
  BG_SIDEBAR:       'var(--bg-sidebar)',

  // Borders
  BORDER_PRIMARY:   'var(--border-primary)',
  BORDER_SECONDARY: 'var(--border-secondary)',
  BORDER_HOVER:     'var(--border-hover)',

  // Text
  TEXT_PRIMARY:     'var(--text-primary)',
  TEXT_SECONDARY:   'var(--text-secondary)',
  TEXT_TERTIARY:    'var(--text-tertiary)',

  // Spacing (useful for dynamic padding/margin in JSX)
  SPACE_1:  'var(--space-1)',
  SPACE_2:  'var(--space-2)',
  SPACE_3:  'var(--space-3)',
  SPACE_4:  'var(--space-4)',
  SPACE_6:  'var(--space-6)',
  SPACE_8:  'var(--space-8)',

  // Radius
  RADIUS_SM:   'var(--radius-sm)',
  RADIUS_MD:   'var(--radius-md)',
  RADIUS_LG:   'var(--radius-lg)',
  RADIUS_FULL: 'var(--radius-full)',

  // Transitions
  TRANSITION_FAST:   'var(--transition-fast)',
  TRANSITION_NORMAL: 'var(--transition-normal)',
};


// ─── Helpers ──────────────────────────────────────────────────────────────────

/**
 * Pick the right raw DARK or LIGHT value from a COLORS entry.
 * Used by ThemeProvider to build Ant Design token config.
 *
 * @example
 * getThemeColor('PRIMARY', isDark)             // '#4A90E2' or '#3B82F6'
 * getThemeColor('PRIMARY', isDark, 'HOVER')    // '#5BA3F5' or '#2563EB'
 * getThemeColor('SUCCESS', isDark, 'BORDER')   // rgba border string
 */
export const getThemeColor = (colorType, isDark = true, variant = 'default') => {
  const color = COLORS[colorType];
  if (!color) return COLORS.PRIMARY[isDark ? 'DARK' : 'LIGHT'];

  const prefix = isDark ? 'DARK' : 'LIGHT';

  if (variant === 'default') return color[prefix] ?? color[`${prefix}_PRIMARY`];

  return color[`${prefix}_${variant.toUpperCase()}`] ?? color[prefix];
};

/**
 * Shorthand to build a var() reference from a raw CSS variable name.
 * @example cssVar('color-primary') → 'var(--color-primary)'
 */
export const cssVar = (name) =>
  `var(${name.startsWith('--') ? name : `--${name}`})`;


export default COLORS;