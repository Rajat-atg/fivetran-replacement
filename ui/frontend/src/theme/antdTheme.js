import colors from "./colors";

const antdTheme = {
  token: {
    // Brand - DataBridge Green
    colorPrimary: colors.green,
    colorSuccess: colors.green500,
    colorWarning: colors.amber,
    colorError: colors.red500,
    colorInfo: colors.blue500,

    // Background - Light theme
    colorBgBase: colors.white,
    colorBgContainer: colors.cardBg,
    colorBgElevated: colors.white,
    colorBgLayout: colors.pageBg,
    colorBgSpotlight: colors.white,

    // Border
    colorBorder: colors.border,
    colorBorderSecondary: colors.borderLight,
    borderRadius: 8,
    borderRadiusLG: 12,
    borderRadiusSM: 6,

    // Text
    colorText: "#000000",
    colorTextSecondary: colors.gray400,
    colorTextTertiary: colors.gray500,
    colorTextQuaternary: colors.gray500,
    colorTextDisabled: colors.gray400,
    colorTextPlaceholder: colors.gray400,

    // Typography
    fontFamily: "'Inter', -apple-system, BlinkMacSystemFont, sans-serif",
    fontSize: 14,
    fontSizeLG: 16,
    fontSizeSM: 12,
    lineHeight: 1.6,

    // Input / Form
    controlHeight: 40,
    controlHeightLG: 48,
    controlHeightSM: 32,
    controlOutline: "rgba(59, 109, 17, 0.15)",
    controlOutlineWidth: 3,
    colorFillSecondary: colors.pageBg,
    colorFillTertiary: colors.borderLight,

    // Shadows - Flat design, minimal shadows
    boxShadow: "0 1px 2px rgba(0,0,0,0.04)",
    boxShadowSecondary: "0 1px 4px rgba(0,0,0,0.06)",

    // Motion
    motionDurationFast: "0.15s",
    motionDurationMid: "0.2s",
    motionDurationSlow: "0.3s",

    // Component specific
    colorBgMask: "rgba(0,0,0,0.45)",
  },

  components: {
    Button: {
      primaryColor: colors.white,
      defaultBg: colors.white,
      defaultBorderColor: colors.border,
      defaultColor: colors.gray600,
      primaryShadow: "none",
      dangerShadow: "none",
    },
    Input: {
      colorBgContainer: colors.white,
      activeBorderColor: colors.green,
      hoverBorderColor: colors.greenLight,
      activeShadow: `0 0 0 3px rgba(59, 109, 17, 0.1)`,
    },
    Card: {
      colorBgContainer: colors.white,
      colorBorderSecondary: colors.border,
      boxShadow: "none",
    },
    Menu: {
      darkItemBg: colors.sidebarBg,
      darkSubMenuItemBg: colors.sidebarBg,
      darkItemSelectedBg: colors.sidebarHover,
      darkItemColor: colors.gray300,
      darkItemHoverBg: "rgba(255,255,255,0.05)",
      darkItemSelectedColor: colors.greenLight,
    },
    Table: {
      colorBgContainer: colors.white,
      headerBg: colors.pageBg,
      rowHoverBg: "rgba(0,0,0,0.02)",
      borderColor: colors.border,
    },
    Modal: {
      contentBg: colors.white,
      headerBg: colors.white,
    },
    Tabs: {
      inkBarColor: colors.green,
      itemSelectedColor: colors.green,
      itemColor: colors.gray400,
      itemHoverColor: colors.gray600,
    },
    Tag: {
      defaultBg: colors.pageBg,
      defaultColor: colors.gray600,
    },
    Select: {
      colorBgContainer: colors.white,
      colorBgElevated: colors.white,
      optionSelectedBg: colors.greenBg,
    },
    Notification: {
      colorBgElevated: colors.white,
    },
    Message: {
      colorBgElevated: colors.white,
    },
    Segmented: {
      itemSelectedBg: colors.white,
      trackBg: colors.pageBg,
    },
  },
};

export default antdTheme;