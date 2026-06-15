import { createSlice } from "@reduxjs/toolkit";

const LS_KEY = "app-theme";

const themeSlice = createSlice({
  name: "theme",
  initialState: {
    mode: "dark", // default; overridden by preloadedState from store
  },
  reducers: {
    /** Toggle between 'dark' and 'light' */
    toggleTheme(state) {
      state.mode = state.mode === "dark" ? "light" : "dark";
    },
    /** Set an explicit mode: 'dark' | 'light' */
    setTheme(state, action) {
      state.mode = action.payload;
    },
  },
});

export const { toggleTheme, setTheme } = themeSlice.actions;

/** Selector — use in any component via useSelector(selectThemeMode) */
export const selectThemeMode = (state) => state.theme.mode;

/** Selector — true when dark mode is active */
export const selectIsDark = (state) => state.theme.mode === "dark";

export { LS_KEY as THEME_LS_KEY };

export default themeSlice.reducer;
