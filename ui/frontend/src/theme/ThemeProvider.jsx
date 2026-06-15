import React from "react";
import { ConfigProvider, theme as antdTheme } from "antd";
import useTheme from "../features/theme/useTheme";
import { COLORS } from "../theme/colors";

const ThemeProvider = ({ children }) => {
  const { theme: appTheme, isDark } = useTheme();

  const themeConfig = {
    algorithm: isDark ? antdTheme.darkAlgorithm : antdTheme.defaultAlgorithm,
    token: {
      // ─── Brand Colors (Primary & Secondary) ─────────────────
      colorPrimary: isDark ? COLORS.PRIMARY.DARK : COLORS.PRIMARY.LIGHT,
      colorPrimaryHover: isDark ? COLORS.PRIMARY.DARK_HOVER : COLORS.PRIMARY.LIGHT_HOVER,
      colorPrimaryActive: isDark ? COLORS.PRIMARY.DARK_ACTIVE : COLORS.PRIMARY.LIGHT_ACTIVE,
      
      // ─── Status Colors ───────────────────────────────────────
      colorSuccess: isDark ? COLORS.SUCCESS.DARK : COLORS.SUCCESS.LIGHT,
      colorWarning: isDark ? COLORS.WARNING.DARK : COLORS.WARNING.LIGHT,
      colorError: isDark ? COLORS.ERROR.DARK : COLORS.ERROR.LIGHT,
      colorInfo: isDark ? COLORS.INFO.DARK : COLORS.INFO.LIGHT,

      // ─── Background ──────────────────────────────────────────
      colorBgBase: isDark ? "#0D1B36" : "#F0F2F5",
      colorBgContainer: isDark ? "rgba(255,255,255,0.04)" : "#FFFFFF",
      colorBgElevated: isDark ? "#0F1E38" : "#FFFFFF",
      colorBgLayout: isDark ? "transparent" : "#F0F2F5",

      // ─── Border ──────────────────────────────────────────────
      colorBorder: isDark ? "rgba(255,255,255,0.08)" : "#E5E7EB",
      colorBorderSecondary: isDark ? "rgba(255,255,255,0.05)" : "#F3F4F6",
      borderRadius: 8,
      borderRadiusLG: 10,
      borderRadiusSM: 6,

      // ─── Text ────────────────────────────────────────────────
      colorText: isDark ? "#FFFFFF" : "#111827",
      colorTextSecondary: isDark ? "#A8B8CC" : "#6B7280",
      colorTextTertiary: isDark ? "#6B829A" : "#9CA3AF",

      // ─── Typography ──────────────────────────────────────────
      fontFamily: "'Inter', -apple-system, BlinkMacSystemFont, sans-serif",
      fontSize: 14,
      fontSizeLG: 16,
      fontSizeSM: 12,
      lineHeight: 1.6,

      // ─── Shadows ─────────────────────────────────────────────
      boxShadow: isDark ? "0 2px 8px rgba(0,0,0,0.25)" : "0 1px 3px rgba(0,0,0,0.05)",
      boxShadowSecondary: isDark ? "0 1px 4px rgba(0,0,0,0.2)" : "0 1px 2px rgba(0,0,0,0.03)",
    },

    components: {
      Button: {
        primaryShadow: "none",
        defaultBg: isDark ? "rgba(255,255,255,0.04)" : "#FFFFFF",
        defaultBorderColor: isDark ? "rgba(255,255,255,0.08)" : "#E5E7EB",
        colorPrimary: isDark ? COLORS.PRIMARY.DARK : COLORS.PRIMARY.LIGHT,
        colorPrimaryHover: isDark ? COLORS.PRIMARY.DARK_HOVER : COLORS.PRIMARY.LIGHT_HOVER,
      },
      Card: {
        boxShadow: isDark ? "none" : "0 1px 3px rgba(0,0,0,0.05)",
        colorBgContainer: isDark ? "rgba(255,255,255,0.04)" : "#FFFFFF",
      },
      Drawer: {
        colorBgElevated: isDark ? "#0F1E38" : "#FFFFFF",
      },
      Table: {
        headerBg: isDark ? "rgba(255,255,255,0.04)" : "#FAFAFA",
        rowHoverBg: isDark ? "rgba(74,144,226,0.06)" : "#F9FAFB",
        borderColor: isDark ? "rgba(255,255,255,0.08)" : "#E5E7EB",
      },
      Tag: {
        defaultBg: isDark ? "rgba(255,255,255,0.06)" : "#F3F4F6",
        defaultColor: isDark ? "#A8B8CC" : "#6B7280",
      },
      Menu: {
        darkItemBg: "#1F2937",
        darkSubMenuItemBg: "#1F2937",
        darkItemSelectedBg: isDark ? "rgba(74, 144, 226, 0.15)" : "rgba(16, 185, 129, 0.15)",
        darkItemColor: "#D1D5DB",
        darkItemHoverBg: "rgba(255, 255, 255, 0.1)",
        darkItemSelectedColor: isDark ? COLORS.PRIMARY.DARK : COLORS.SECONDARY.LIGHT,
      },
      Switch: {
        colorPrimary: isDark ? COLORS.SECONDARY.DARK : COLORS.SECONDARY.LIGHT,
        colorPrimaryHover: isDark ? COLORS.SECONDARY.DARK_HOVER : COLORS.SECONDARY.LIGHT_HOVER,
      },
    },
  };

  return (
    <ConfigProvider theme={themeConfig}>
      {children}
    </ConfigProvider>
  );
};

export default ThemeProvider;